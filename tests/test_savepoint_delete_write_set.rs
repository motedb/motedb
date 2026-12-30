//! 🔴 0.18.9 — `ROLLBACK TO` brings back a row that this transaction
//! INSERTed and then DELETEd after the savepoint.
//!
//! ```sql
//! BEGIN;
//! INSERT INTO b VALUES (1, 1, 1);
//! SAVEPOINT s;
//! DELETE FROM b WHERE id = 1;
//! ROLLBACK TO s;        -- the row is back
//! COMMIT;               -- … and stays
//! ```
//!
//! A DELETE of a row of the write set takes the row out of the write set —
//! it was never written to storage. Nothing was recorded for the savepoint
//! ("never durable, no undo needed"), so after `ROLLBACK TO` the row was
//! gone, and COMMIT made that permanent: the transaction committed a state
//! the SQL never produced. The three paths of DELETE behaved alike: by
//! primary key, by a scan, and the deferred one (a subquery in WHERE).
//!
//! Every script runs on SQLite as well; the table after each step must agree.

use motedb::types::Value;
use motedb::{Database, QueryResult};

const SETUP: [&str; 2] = [
    "CREATE TABLE a (id INTEGER PRIMARY KEY, g INT)",
    "CREATE TABLE b (id INTEGER PRIMARY KEY, k INT, v INT)",
];
const ROWS: [&str; 2] = [
    "INSERT INTO a (id, g) VALUES (1, 1), (2, 2)",
    "INSERT INTO b (id, k, v) VALUES (10, 1, 100), (11, 1, 101), (12, 2, 102)",
];
const STATE: &str = "SELECT id, k, v FROM b ORDER BY id";

fn setup() -> (tempfile::TempDir, Database, rusqlite::Connection) {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP.iter().chain(ROWS.iter()) {
        db.execute(sql).unwrap();
        conn.execute_batch(sql).unwrap();
    }
    (dir, db, conn)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".into(),
        Value::Text(s) => s.as_str().to_string(),
        other => panic!("{other:?}"),
    }
}

fn mote(db: &Database, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let result = db
        .execute(sql)
        .map_err(|e| e.to_string())?
        .materialize()
        .map_err(|e| e.to_string())?;
    Ok(match result {
        QueryResult::Select { rows, .. } => {
            rows.iter().map(|r| r.iter().map(fmt).collect()).collect()
        }
        QueryResult::Modification { affected_rows } => {
            vec![vec![format!("affected {affected_rows}")]]
        }
        _ => Vec::new(),
    })
}

fn sqlite(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    use rusqlite::types::ValueRef;
    let mut st = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = st.column_count();
    if n == 0 {
        let affected = st.execute([]).map_err(|e| e.to_string())?;
        return Ok(vec![vec![format!("affected {affected}")]]);
    }
    let mut out = Vec::new();
    let mut rs = st.query([]).map_err(|e| e.to_string())?;
    while let Some(r) = rs.next().map_err(|e| e.to_string())? {
        let mut cells = Vec::with_capacity(n);
        for i in 0..n {
            cells.push(match r.get_ref(i).unwrap() {
                ValueRef::Null => "NULL".into(),
                ValueRef::Integer(i) => i.to_string(),
                ValueRef::Real(f) => format!("{f}"),
                ValueRef::Text(t) => String::from_utf8_lossy(t).to_string(),
                ValueRef::Blob(b) => format!("{b:?}"),
            });
        }
        out.push(cells);
    }
    Ok(out)
}

/// Run the script on both engines. Every statement must give the same
/// affected rows, and `SELECT`s the same rows.
fn same_script(steps: &[&str]) {
    let (_dir, db, conn) = setup();
    for sql in steps {
        let upper = sql.trim_start().to_uppercase();
        if ["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"]
            .iter()
            .any(|kw| upper.starts_with(kw))
        {
            mote(&db, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            conn.execute_batch(sql).unwrap();
            continue;
        }
        let m = mote(&db, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let s = sqlite(&conn, sql).unwrap_or_else(|e| panic!("{sql}: sqlite: {e}"));
        assert_eq!(m, s, "{sql}");
    }
}

#[test]
fn delete_by_primary_key_after_the_savepoint() {
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (1, 1, 1), (2, 2, 2)",
        "SAVEPOINT s",
        "DELETE FROM b WHERE id = 1",
        STATE,
        "ROLLBACK TO s",
        STATE,
        "COMMIT",
        STATE,
    ]);
}

#[test]
fn delete_by_a_scan_after_the_savepoint() {
    // storage rows and rows of the write set deleted together: the first
    // came back after ROLLBACK TO, the second did not
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (1, 1, 1), (2, 2, 2)",
        "SAVEPOINT s",
        "DELETE FROM b WHERE k = 1",
        STATE,
        "ROLLBACK TO s",
        STATE,
        "DELETE FROM b",
        STATE,
        "ROLLBACK TO s",
        STATE,
        "COMMIT",
        STATE,
    ]);
}

#[test]
fn delete_with_a_subquery_in_where_after_the_savepoint() {
    // the deferred path: the subquery is evaluated against the table as it
    // was when the statement began
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)",
        "SAVEPOINT s",
        "DELETE FROM b WHERE id IN (SELECT id FROM a WHERE g <= 2)",
        STATE,
        "ROLLBACK TO s",
        STATE,
        "DELETE FROM b WHERE NOT EXISTS (SELECT 1 FROM a WHERE a.g = b.k)",
        STATE,
        "ROLLBACK TO s",
        STATE,
        "COMMIT",
        STATE,
    ]);
}

#[test]
fn delete_then_insert_the_same_key() {
    // after ROLLBACK TO the row is the one inserted before the savepoint
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (20, 3, 30)",
        "SAVEPOINT s",
        "DELETE FROM b WHERE id = 20",
        "INSERT INTO b (id, k, v) VALUES (20, 4, 40)",
        STATE,
        "ROLLBACK TO s",
        STATE,
        "COMMIT",
        STATE,
    ]);
    // … and the other way round: inserted after the savepoint, deleted,
    // rolled back — gone, it was never there
    same_script(&[
        "BEGIN",
        "SAVEPOINT s",
        "INSERT INTO b (id, k, v) VALUES (20, 3, 30)",
        "DELETE FROM b WHERE id = 20",
        "INSERT INTO b (id, k, v) VALUES (20, 4, 40)",
        "ROLLBACK TO s",
        STATE,
        "COMMIT",
        STATE,
    ]);
}

#[test]
fn nested_savepoints() {
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (30, 3, 30)",
        "SAVEPOINT s3",
        "DELETE FROM b WHERE id = 30",
        "SAVEPOINT s4",
        "DELETE FROM b WHERE id = 10",
        "SELECT id FROM b WHERE id IN (10, 30) ORDER BY id",
        "ROLLBACK TO s4",
        "SELECT id FROM b WHERE id IN (10, 30) ORDER BY id",
        "ROLLBACK TO s3",
        "SELECT id FROM b WHERE id IN (10, 30) ORDER BY id",
        // a second ROLLBACK TO the same savepoint changes nothing
        "ROLLBACK TO s3",
        "SELECT id FROM b WHERE id IN (10, 30) ORDER BY id",
        "COMMIT",
        "SELECT id FROM b WHERE id IN (10, 30) ORDER BY id",
    ]);
}

#[test]
fn release_keeps_the_delete() {
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (1, 1, 1)",
        "SAVEPOINT s",
        "DELETE FROM b WHERE id = 1",
        "RELEASE s",
        STATE,
        "COMMIT",
        STATE,
    ]);
}

#[test]
fn delete_update_and_upsert_around_the_savepoint() {
    // an UPDATE of the row after ROLLBACK TO sees the restored row; an
    // INSERT OR REPLACE of it then a ROLLBACK TO gives the earlier version
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (1, 1, 1)",
        "SAVEPOINT s",
        "DELETE FROM b WHERE id = 1",
        "UPDATE b SET v = 9 WHERE id = 1",
        "ROLLBACK TO s",
        "UPDATE b SET v = v + 1 WHERE id = 1",
        STATE,
        "SAVEPOINT s2",
        "INSERT OR REPLACE INTO b (id, k, v) VALUES (1, 7, 77)",
        "DELETE FROM b WHERE id = 11",
        "ROLLBACK TO s2",
        STATE,
        "COMMIT",
        STATE,
    ]);
}

#[test]
fn a_full_rollback_drops_the_row() {
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (1, 1, 1)",
        "SAVEPOINT s",
        "DELETE FROM b WHERE id = 1",
        "ROLLBACK TO s",
        STATE,
        "ROLLBACK",
        STATE,
    ]);
}

#[test]
fn executemany_delete_after_the_savepoint() {
    let (_dir, db, conn) = setup();
    let run = |sql: &str| {
        db.execute(sql).unwrap();
        conn.execute_batch(sql).unwrap();
    };
    run("BEGIN");
    run("INSERT INTO b (id, k, v) VALUES (1, 1, 1), (2, 2, 2)");
    run("SAVEPOINT s");
    let n = db
        .execute_prepared_many("DELETE FROM b WHERE id = ?", vec![vec![Value::Integer(1)]])
        .unwrap();
    assert_eq!(n, 1);
    conn.execute("DELETE FROM b WHERE id = 1", []).unwrap();
    run("ROLLBACK TO s");
    let m = mote(&db, STATE).unwrap();
    let s = sqlite(&conn, STATE).unwrap();
    assert_eq!(m, s);
    assert!(m.contains(&vec!["1".to_string(), "1".into(), "1".into()]));
    run("COMMIT");
    assert_eq!(mote(&db, STATE).unwrap(), sqlite(&conn, STATE).unwrap());
}
