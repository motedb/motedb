//! 🔴 0.18.9 — the batch (vectorized) paths on three more shapes, on a table
//! that has deleted or updated rows:
//!
//! * `COUNT(DISTINCT col)` — in the accumulator, so the no-group aggregate
//!   and GROUP BY fold it (1M rows: `COUNT(DISTINCT g)` 76 → 0.7 ms,
//!   `SELECT g, COUNT(DISTINCT v) … GROUP BY g` 141 → 4 ms).
//! * `SELECT DISTINCT col FROM t [WHERE …]` — the distinct rows read off the
//!   column batches, one typed set for a single column (1M rows: 70 → 3 ms,
//!   with a WHERE 94 → 6 ms). NULL is one value of the set.
//! * `… FROM a JOIN b ON … GROUP BY …` with a deleted or updated row on
//!   either side (1M rows: 208 → 9 ms), and `SELECT g FROM t GROUP BY g`
//!   with no aggregate (101 → 2 ms).
//!
//! Until now each of these left the batch path on the first tombstone or was
//! never on it: they ran on the row path, materializing every row.
//!
//! Every statement is also run on SQLite; the rows must agree as sets (and
//! in order where the statement orders them).

use motedb::types::Value;
use motedb::{Database, QueryResult};

const CREATE: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, g INT, f FLOAT, s TEXT, \
                       b BOOLEAN, ts TIMESTAMP, d DATE)";

/// The ten rows, a bottom segment, then an UPDATE, a DELETE and an INSERT —
/// the shapes below meet a tombstone and a stale version in the tail.
const WRITES: [&str; 5] = [
    SETUP_ROWS,
    "CHECKPOINT",
    "UPDATE t SET g = 3 WHERE id = 1",
    "DELETE FROM t WHERE id = 7",
    "INSERT INTO t (id, g, f, s, b, ts, d) VALUES (13, 1, 1.5, 'd', FALSE, \
     '2024-01-06 00:00:00', '2024-05-15')",
];

fn setup() -> (tempfile::TempDir, Database, rusqlite::Connection) {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in std::iter::once(CREATE).chain(WRITES) {
        db.execute(sql).unwrap();
        if sql != "CHECKPOINT" {
            conn.execute_batch(sql).unwrap();
        }
    }
    (dir, db, conn)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => {
            if f.trunc() == *f && f.abs() < 1e15 {
                format!("{}", *f as i64)
            } else {
                format!("{f}")
            }
        }
        Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        Value::Timestamp(t) => t.as_micros().to_string(),
        Value::Date(d) => d.days().to_string(),
        other => panic!("{other:?}"),
    }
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
    rows.iter().map(|r| r.iter().map(fmt).collect()).collect()
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    use rusqlite::types::ValueRef;
    let mut st = conn.prepare(sql).unwrap();
    let n = st.column_count();
    let mut rows = st.query([]).unwrap();
    let mut out = Vec::new();
    while let Some(r) = rows.next().unwrap() {
        let mut cells = Vec::with_capacity(n);
        for i in 0..n {
            cells.push(match r.get_ref(i).unwrap() {
                ValueRef::Null => "NULL".to_string(),
                ValueRef::Integer(i) => i.to_string(),
                ValueRef::Real(f) => {
                    if f.trunc() == f && f.abs() < 1e15 {
                        format!("{}", f as i64)
                    } else {
                        format!("{f}")
                    }
                }
                // SQLite hands a TIMESTAMP / DATE column back as text
                ValueRef::Text(t) => {
                    let t = String::from_utf8_lossy(t).to_string();
                    if t.contains(' ') {
                        match motedb::types::Timestamp::parse_iso(&t) {
                            Some(ts) => ts.as_micros().to_string(),
                            None => t,
                        }
                    } else if let Some(d) = motedb::types::Date::parse(&t) {
                        d.days().to_string()
                    } else {
                        t
                    }
                }
                ValueRef::Blob(b) => format!("{b:?}"),
            });
        }
        out.push(cells);
    }
    out
}

/// The rows must equal SQLite's as a set; when `ordered`, also in order.
fn same_as_sqlite(db: &Database, conn: &rusqlite::Connection, sql: &str, ordered: bool) {
    let mut got = run(db, sql);
    let mut want = sqlite_rows(conn, sql);
    if !ordered {
        got.sort();
        want.sort();
    }
    assert_eq!(got, want, "{sql}");
}

const SETUP_ROWS: &str = "INSERT INTO t (id, g, f, s, b, ts, d) VALUES \
    (1, 1, 1.5, 'a', TRUE, '2024-01-02 00:00:00', '2024-02-15'), \
    (2, 2, 3, 'b', FALSE, '2024-01-03 00:00:00', '2024-03-15'), \
    (3, NULL, NULL, NULL, NULL, NULL, NULL), \
    (4, 2, 3, 'b', TRUE, '2024-01-03 00:00:00', '2024-03-15'), \
    (5, 1, 1.5, 'c', FALSE, '2024-01-02 00:00:00', '2024-02-15'), \
    (6, 3, 4.5, 'a', TRUE, '2024-01-04 00:00:00', '2024-04-15'), \
    (7, 2, NULL, 'b', NULL, '2024-01-03 00:00:00', '2024-03-15'), \
    (8, 1, 1.5, 'a', FALSE, '2024-01-05 00:00:00', '2024-02-15'), \
    (9, NULL, 3, 'c', TRUE, '2024-01-02 00:00:00', NULL), \
    (10, 3, 4.5, 'a', TRUE, '2024-01-04 00:00:00', '2024-04-15')";

#[test]
fn count_distinct_on_every_column_type() {
    let (_dir, db, conn) = setup();
    for sql in [
        "SELECT COUNT(DISTINCT g) FROM t",
        "SELECT COUNT(DISTINCT f) FROM t",
        "SELECT COUNT(DISTINCT s) FROM t",
        "SELECT COUNT(DISTINCT b) FROM t",
        "SELECT COUNT(DISTINCT ts) FROM t",
        "SELECT COUNT(DISTINCT d) FROM t",
        "SELECT COUNT(DISTINCT id) FROM t",
        "SELECT COUNT(DISTINCT g), COUNT(DISTINCT f), COUNT(DISTINCT s), COUNT(*) FROM t",
        "SELECT COUNT(DISTINCT g), SUM(g), MIN(s), MAX(f) FROM t",
        "SELECT COUNT(DISTINCT g) AS c FROM t",
        "SELECT COUNT(DISTINCT t.g) FROM t",
    ] {
        same_as_sqlite(&db, &conn, sql, true);
    }
    assert_eq!(run(&db, "SELECT COUNT(DISTINCT g) FROM t"), vec![vec!["3"]]);
    assert_eq!(run(&db, "SELECT COUNT(DISTINCT s) FROM t"), vec![vec!["4"]]);
    assert_eq!(
        run(&db, "SELECT COUNT(DISTINCT id) FROM t"),
        vec![vec!["10"]]
    );
}

#[test]
fn count_distinct_with_a_where() {
    let (_dir, db, conn) = setup();
    for sql in [
        // AND chain, OR, NOT, LIKE, IS NULL, IN — the predicate shapes M1 compiles
        "SELECT COUNT(DISTINCT g) FROM t WHERE f > 2",
        "SELECT COUNT(DISTINCT s) FROM t WHERE b = TRUE AND g < 3",
        "SELECT COUNT(DISTINCT g) FROM t WHERE b = TRUE OR g > 2",
        "SELECT COUNT(DISTINCT g) FROM t WHERE NOT (g > 1)",
        "SELECT COUNT(DISTINCT f) FROM t WHERE s LIKE 'a%'",
        "SELECT COUNT(DISTINCT s) FROM t WHERE f IS NULL",
        "SELECT COUNT(DISTINCT ts) FROM t WHERE g IN (1, 2)",
        "SELECT COUNT(DISTINCT g) FROM t WHERE g > 100",
    ] {
        same_as_sqlite(&db, &conn, sql, true);
    }
}

#[test]
fn count_distinct_in_group_by() {
    let (_dir, db, conn) = setup();
    for sql in [
        "SELECT g, COUNT(DISTINCT f) FROM t GROUP BY g ORDER BY g",
        "SELECT g, COUNT(DISTINCT s), COUNT(*), SUM(f) FROM t GROUP BY g ORDER BY g",
        "SELECT s, COUNT(DISTINCT d), COUNT(DISTINCT b) FROM t GROUP BY s ORDER BY s",
        "SELECT b, COUNT(DISTINCT ts) FROM t WHERE g > 1 GROUP BY b ORDER BY b",
        "SELECT g % 2, COUNT(DISTINCT f) FROM t GROUP BY g % 2 ORDER BY 1",
        // the key alone, no aggregate
        "SELECT g FROM t GROUP BY g ORDER BY g",
        "SELECT s, b FROM t GROUP BY s, b ORDER BY s, b",
        "SELECT g FROM t GROUP BY g",
        "SELECT g FROM t WHERE f > 1 GROUP BY g ORDER BY g",
        "SELECT g FROM t GROUP BY g HAVING COUNT(*) > 1 ORDER BY g",
    ] {
        same_as_sqlite(&db, &conn, sql, sql.contains("ORDER BY"));
    }
}

#[test]
fn distinct_column_with_and_without_a_where() {
    let (_dir, db, conn) = setup();
    for sql in [
        "SELECT DISTINCT g FROM t",
        "SELECT DISTINCT f FROM t",
        "SELECT DISTINCT s FROM t",
        "SELECT DISTINCT b FROM t",
        "SELECT DISTINCT ts FROM t",
        "SELECT DISTINCT d FROM t",
        "SELECT DISTINCT id FROM t",
        "SELECT DISTINCT g AS k FROM t",
        "SELECT DISTINCT g FROM t WHERE f > 2",
        "SELECT DISTINCT s FROM t WHERE b = TRUE AND g < 3",
        "SELECT DISTINCT g FROM t WHERE b = TRUE OR g > 2",
        "SELECT DISTINCT f FROM t WHERE s IS NULL",
        "SELECT DISTINCT ts FROM t WHERE d IS NOT NULL",
        "SELECT DISTINCT g FROM t WHERE g > 100",
        "SELECT DISTINCT g, f FROM t",
        "SELECT DISTINCT g, s, b FROM t",
        "SELECT DISTINCT f, g FROM t WHERE f IS NOT NULL",
        "SELECT DISTINCT g, d FROM t WHERE b = FALSE",
    ] {
        same_as_sqlite(&db, &conn, sql, false);
    }
    // NULL is one value of the set
    let rows = run(&db, "SELECT DISTINCT g FROM t");
    assert_eq!(rows.len(), 4);
    assert!(rows.contains(&vec!["NULL".to_string()]));
    // the order is the one the scan gives: by the row id a value first appears at
    assert_eq!(
        run(&db, "SELECT DISTINCT g FROM t"),
        vec![vec!["3"], vec!["2"], vec!["NULL"], vec!["1"]]
    );
    assert_eq!(
        run(&db, "SELECT DISTINCT b FROM t"),
        vec![vec!["1"], vec!["0"], vec!["NULL"]]
    );
}

#[test]
fn join_group_by_with_deleted_and_updated_rows() {
    let (_dir, db, conn) = setup();
    let ddl = "CREATE TABLE d2 (id INTEGER PRIMARY KEY, zone INT)";
    db.execute(ddl).unwrap();
    conn.execute_batch(ddl).unwrap();
    let rows = "INSERT INTO d2 (id, zone) VALUES (0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)";
    db.execute(rows).unwrap();
    conn.execute_batch(rows).unwrap();
    let del = "DELETE FROM d2 WHERE id = 4";
    db.execute(del).unwrap();
    conn.execute_batch(del).unwrap();
    for sql in [
        "SELECT d2.zone, COUNT(*), SUM(t.f) FROM t JOIN d2 ON t.g = d2.id GROUP BY d2.zone ORDER BY 1",
        "SELECT t.g, COUNT(*), MAX(t.f) FROM t JOIN d2 ON t.g = d2.id GROUP BY t.g ORDER BY 1",
        "SELECT d2.zone, COUNT(*) FROM t JOIN d2 ON t.g = d2.id WHERE t.b = TRUE GROUP BY d2.zone ORDER BY 1",
        "SELECT d2.zone, COUNT(DISTINCT t.s) FROM t JOIN d2 ON t.g = d2.id GROUP BY d2.zone ORDER BY 1",
        "SELECT t.g, t.b, COUNT(*) FROM t JOIN d2 ON t.g = d2.id GROUP BY t.g, t.b ORDER BY 1, 2",
        "SELECT COUNT(*) FROM t JOIN d2 ON t.g = d2.id",
        "SELECT t.id, d2.id FROM t JOIN d2 ON t.id = d2.id ORDER BY t.id",
    ] {
        same_as_sqlite(&db, &conn, sql, true);
    }
}

#[test]
fn distinct_and_count_distinct_after_more_writes() {
    // a second round of writes on top: updates of updated rows, deletes of
    // re-inserted keys, NULLs everywhere
    let (_dir, db, conn) = setup();
    for sql in [
        "UPDATE t SET g = 1 WHERE id IN (2, 4)",
        "DELETE FROM t WHERE id IN (5, 9)",
        "INSERT INTO t (id, g, f, s, b, ts, d) VALUES (11, 3, 4.5, 'a', TRUE, '2024-01-04 00:00:00', '2024-04-15'), \
         (12, NULL, NULL, NULL, NULL, NULL, NULL)",
        "UPDATE t SET s = 'z' WHERE id < 4",
        "DELETE FROM t WHERE g = 3 AND id > 6",
    ] {
        db.execute(sql).unwrap();
        conn.execute_batch(sql).unwrap();
    }
    for sql in [
        "SELECT COUNT(DISTINCT g) FROM t",
        "SELECT COUNT(DISTINCT s) FROM t",
        "SELECT COUNT(DISTINCT g) FROM t WHERE b = TRUE",
        "SELECT g, COUNT(DISTINCT s) FROM t GROUP BY g ORDER BY g",
        "SELECT DISTINCT g FROM t",
        "SELECT DISTINCT s FROM t",
        "SELECT DISTINCT s FROM t WHERE f IS NOT NULL",
        "SELECT DISTINCT g, s FROM t",
        "SELECT g FROM t GROUP BY g ORDER BY g",
    ] {
        same_as_sqlite(&db, &conn, sql, sql.contains("ORDER BY"));
    }
}
