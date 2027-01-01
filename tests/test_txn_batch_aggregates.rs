//! 🔴 0.18.9 — aggregates and `GROUP BY` inside a transaction run on the
//! batch path: over the stored rows, with the transaction's own writes
//! applied — the stored rows it deleted or updated are cut out of the
//! segments before the fold, the rows it inserted (and the new version of
//! every row it updated) are folded in after it.
//!
//! Until now the batch paths declined inside a transaction and every such
//! statement materialized the whole table (1M rows and one updated row:
//! `SELECT COUNT(*)` 85 ms against 6 µs, `SUM(v)` 89 against 0.3,
//! `GROUP BY g` 1000 against 7.5).
//!
//! Every aggregate is exact, a floating-point sum, MIN / MAX and `COUNT
//! (DISTINCT …)` included: nothing is taken back out of an accumulator.
//! `SELECT DISTINCT c[, …]` and `… ORDER BY <column> LIMIT n [OFFSET m]` run
//! on their batch paths inside the transaction the same way (1M rows and one
//! updated row: 740 → 3 ms and 290 → 1.9 ms).
//!
//! Each step of the transaction is followed by the same battery of
//! statements on MoteDB and on SQLite; the rows must agree (as sets, and in
//! order where the statement orders them).

use motedb::types::Value;
use motedb::{Database, QueryResult};

const CREATE: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, g INT, v INT, f FLOAT, s TEXT, \
                       b BOOLEAN, ts TIMESTAMP, d DATE)";

fn setup(rows: i64) -> (tempfile::TempDir, Database, rusqlite::Connection) {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    db.execute(CREATE).unwrap();
    conn.execute_batch(CREATE).unwrap();
    // several chunks: a table of more than one segment
    let mut id = 1;
    while id <= rows {
        let end = (id + 500 - 1).min(rows);
        let mut sql = String::from("INSERT INTO t (id, g, v, f, s, b, ts, d) VALUES ");
        for i in id..=end {
            if i > id {
                sql.push_str(", ");
            }
            let (g, v, f, s, b): (String, String, String, String, String) = match i % 7 {
                0 => (
                    "NULL".into(),
                    "NULL".into(),
                    "NULL".into(),
                    "NULL".into(),
                    "NULL".into(),
                ),
                k => (
                    (k % 4).to_string(),
                    ((i * 13) % 97).to_string(),
                    format!("{}", (i % 9) as f64 / 4.0 - 1.0),
                    format!("'s{}'", i % 5),
                    if i % 3 == 0 {
                        "TRUE".to_string()
                    } else {
                        "FALSE".to_string()
                    },
                ),
            };
            let d1 = 1 + (i % 27);
            let d2 = 1 + (i % 28);
            sql.push_str(&format!(
                "({i}, {g}, {v}, {f}, {s}, {b}, '2024-01-{d1:02} 10:00:00', '2024-03-{d2:02}')",
                i = i,
                g = g,
                v = v,
                f = f,
                s = s,
                b = b,
                d1 = d1,
                d2 = d2
            ));
        }
        db.execute(&sql).unwrap();
        conn.execute_batch(&sql).unwrap();
        id = end + 1;
    }
    db.execute("CHECKPOINT").unwrap();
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

fn run(db: &Database, sql: &str) -> Result<Vec<Vec<String>>, String> {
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

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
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
                ValueRef::Real(f) => fmt(&Value::Float(f)),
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
    Ok(out)
}

/// Every statement on both engines: the same affected rows, and the same
/// rows (as sets unless `ORDER BY` orders them).
fn both(db: &Database, conn: &rusqlite::Connection, sql: &str) {
    let m = run(db, sql);
    let s = sqlite_rows(conn, sql);
    let (m, s) = match (m, s) {
        (Ok(m), Ok(s)) => (m, s),
        (Err(e), Ok(_)) => panic!("{sql}: {e}"),
        (Ok(_), Err(e)) => panic!("{sql}: sqlite failed: {e}"),
        (Err(e1), Err(e2)) => panic!("{sql}: both failed: {e1} / {e2}"),
    };
    let mut m = m;
    let mut s = s;
    if !sql.contains("ORDER BY") {
        m.sort();
        s.sort();
    }
    assert_eq!(m, s, "{sql}");
}

const BATTERY: &[&str] = &[
    "SELECT COUNT(*) FROM t",
    "SELECT COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v) FROM t",
    "SELECT SUM(f), AVG(f), MIN(f), MAX(f) FROM t",
    "SELECT MIN(s), MAX(s), COUNT(DISTINCT s), COUNT(DISTINCT g) FROM t",
    "SELECT MIN(ts), MAX(ts), MIN(d), MAX(d), SUM(b), COUNT(b) FROM t",
    "SELECT COUNT(*), SUM(v), MIN(v), MAX(v) FROM t WHERE g = 2",
    "SELECT COUNT(*), SUM(f), MIN(s), MAX(s) FROM t WHERE v > 40 AND v < 90",
    "SELECT COUNT(DISTINCT v), MIN(v), MAX(v) FROM t WHERE g IS NULL OR g >= 2",
    "SELECT COUNT(*) FROM t WHERE s LIKE 's1%' AND b = TRUE",
    "SELECT COUNT(*), SUM(v) FROM t WHERE NOT (v < 50)",
    "SELECT g, COUNT(*), SUM(v), MIN(v), MAX(v) FROM t GROUP BY g",
    "SELECT g, COUNT(*), COUNT(DISTINCT v % 10), MIN(f), MAX(f), COUNT(DISTINCT s) FROM t GROUP BY g",
    "SELECT g, b, COUNT(*), SUM(v) FROM t GROUP BY g, b",
    "SELECT g FROM t GROUP BY g",
    "SELECT v % 3 AS k, COUNT(*), MAX(v) FROM t GROUP BY v % 3 ORDER BY k",
    "SELECT g, SUM(v) AS total FROM t GROUP BY g ORDER BY total DESC, g LIMIT 2",
    "SELECT g, MIN(s), MAX(ts), MIN(d) FROM t GROUP BY g ORDER BY g",
    "SELECT g, COUNT(*) FROM t WHERE v > 20 GROUP BY g HAVING COUNT(*) > 0 ORDER BY g",
    // DISTINCT on the batch path too (compared as sets: the order of a
    // DISTINCT without ORDER BY is the engine's)
    "SELECT DISTINCT g FROM t",
    "SELECT DISTINCT g, b FROM t",
    "SELECT DISTINCT s FROM t WHERE v > 50",
    "SELECT DISTINCT v % 10 FROM t WHERE g IS NOT NULL AND b = TRUE",
    "SELECT COUNT(*) FROM t WHERE g IN (SELECT DISTINCT g FROM t)",
    // `… ORDER BY <列> LIMIT n [OFFSET m]` on the batch path — only the sort
    // column is projected, so tied rows give the same row whichever is taken
    "SELECT v FROM t ORDER BY v DESC LIMIT 7",
    "SELECT v FROM t WHERE g = 2 ORDER BY v LIMIT 5",
    "SELECT ts FROM t WHERE g = 1 ORDER BY ts DESC LIMIT 4 OFFSET 2",
    "SELECT g FROM t ORDER BY g DESC LIMIT 3 OFFSET 1",
    "SELECT b FROM t WHERE v > 10 ORDER BY b LIMIT 6",
    "SELECT s FROM t WHERE g IS NULL ORDER BY s DESC LIMIT 3",
    "SELECT f FROM t WHERE b = FALSE AND v IS NOT NULL ORDER BY f DESC LIMIT 9 OFFSET 1",
    "SELECT d FROM t ORDER BY d LIMIT 4",
];

fn battery(db: &Database, conn: &rusqlite::Connection) {
    for sql in BATTERY {
        both(db, conn, sql);
    }
}

fn step(db: &Database, conn: &rusqlite::Connection, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    conn.execute_batch(sql).unwrap();
}

#[test]
fn every_kind_of_write_inside_the_transaction() {
    let (_dir, db, conn) = setup(3000);
    step(&db, &conn, "BEGIN");
    battery(&db, &conn);
    // buffered UPDATEs: values, groups, the rows holding MIN and MAX
    for sql in [
        "UPDATE t SET v = 1000 WHERE id = 1",
        "UPDATE t SET v = -1000, f = 0.25, s = 'zzz' WHERE id = 2",
        "UPDATE t SET g = 3 WHERE g = 1",
        "UPDATE t SET v = NULL, f = NULL WHERE id < 40",
        "UPDATE t SET ts = '2023-01-01 00:00:00', d = '2020-01-01' WHERE id = 7",
        "UPDATE t SET b = TRUE",
    ] {
        step(&db, &conn, sql);
        battery(&db, &conn);
    }
    // buffered DELETEs: the extreme rows, whole groups
    for sql in [
        "DELETE FROM t WHERE id = 1",
        "DELETE FROM t WHERE id = 2",
        "DELETE FROM t WHERE g = 3",
        "DELETE FROM t WHERE v IS NULL",
        "DELETE FROM t WHERE id > 2900",
    ] {
        step(&db, &conn, sql);
        battery(&db, &conn);
    }
    // INSERTs: new rows, a new group, a new extreme, then some of them again
    for sql in [
        "INSERT INTO t (id, g, v, f, s, b, ts, d) VALUES (5001, 9, 5000, 9.5, 'new', TRUE, \
         '2030-06-01 12:00:00', '2031-01-01')",
        "INSERT INTO t (id, g, v, f, s, b) VALUES (5002, 9, NULL, NULL, NULL, NULL), \
         (5003, NULL, -5, -2.75, 's2', FALSE)",
        "UPDATE t SET v = 6000 WHERE id = 5001",
        "DELETE FROM t WHERE id = 5002",
        "INSERT INTO t (id, g, v) VALUES (5004, 9, 1)",
        // a stored row written to storage by the transaction itself
        "INSERT INTO t (id, g, v, s) VALUES (100, 7, 700, 'replaced') \
         ON CONFLICT (id) DO UPDATE SET v = excluded.v, s = excluded.s",
        "INSERT OR REPLACE INTO t (id, g, v, f, s, b, ts, d) VALUES (101, 7, 701, 1.5, 'rep', \
         TRUE, '2024-05-05 05:05:05', '2024-06-06')",
        // a deleted key inserted again under its old id
        "INSERT INTO t (id, g, v, f, s, b, ts, d) VALUES (2, 2, 2222, 2.5, 'again', TRUE, \
         '2024-02-02 02:02:02', '2024-02-02')",
    ] {
        step(&db, &conn, sql);
        battery(&db, &conn);
    }
    step(&db, &conn, "COMMIT");
    battery(&db, &conn);
}

#[test]
fn the_values_themselves() {
    let (_dir, db, _conn) = setup(3000);
    step(&db, &_conn, "BEGIN");
    step(&db, &_conn, "UPDATE t SET v = 1000 WHERE id = 1");
    step(&db, &_conn, "UPDATE t SET v = -1000 WHERE id = 2");
    let m = run(&db, "SELECT MIN(v), MAX(v), COUNT(*), SUM(v) FROM t").unwrap();
    assert_eq!(
        &m[0][..3],
        &["-1000".to_string(), "1000".into(), "3000".into()]
    );
    step(&db, &_conn, "DELETE FROM t WHERE id = 2");
    // the row that held the minimum is gone: the minimum is the next one
    let m = run(&db, "SELECT MIN(v) FROM t").unwrap();
    assert_eq!(m.len(), 1);
    assert_ne!(m[0][0], "-1000");
    // a group left without a row is not in the result
    step(&db, &_conn, "DELETE FROM t WHERE id = 5001 OR id = 5002");
    step(&db, &_conn, "INSERT INTO t (id, g, v) VALUES (9001, 42, 1)");
    let groups = run(&db, "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY g").unwrap();
    assert!(groups.contains(&vec!["42".to_string(), "1".into()]));
    step(&db, &_conn, "DELETE FROM t WHERE g = 42");
    let groups = run(&db, "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY g").unwrap();
    assert!(!groups.iter().any(|r| r[0] == "42"));
    // COUNT(*) follows every write
    // 3000 rows, one deleted; the inserted 9001 came and went
    step(&db, &_conn, "UPDATE t SET v = v WHERE id < 100");
    assert_eq!(
        run(&db, "SELECT COUNT(*) FROM t").unwrap(),
        vec![vec!["2999".to_string()]]
    );
    step(&db, &_conn, "ROLLBACK");
    assert_eq!(
        run(&db, "SELECT COUNT(*) FROM t").unwrap(),
        vec![vec!["3000".to_string()]]
    );
}

#[test]
fn after_a_committed_transaction_left_a_second_segment() {
    // the stored rows now have shadowing keys: the visibility lists are
    // materialized, and the transaction's writes are cut out of those
    let (_dir, db, conn) = setup(3000);
    step(&db, &conn, "BEGIN");
    for sql in [
        "UPDATE t SET v = v + 1000 WHERE id < 200",
        "DELETE FROM t WHERE id BETWEEN 2500 AND 2600",
        "INSERT INTO t (id, g, v, f, s, b, ts, d) VALUES (4001, 1, 1, 0.5, 'x', TRUE, \
         '2024-04-04 04:04:04', '2024-04-04')",
    ] {
        step(&db, &conn, sql);
    }
    step(&db, &conn, "COMMIT");
    battery(&db, &conn);
    step(&db, &conn, "BEGIN");
    for sql in [
        "UPDATE t SET v = v - 500 WHERE id < 100",
        "UPDATE t SET g = 0 WHERE id BETWEEN 200 AND 2600",
        "DELETE FROM t WHERE id = 4001",
        "INSERT INTO t (id, g, v) VALUES (4002, 5, 7), (4003, 5, 8)",
    ] {
        step(&db, &conn, sql);
        battery(&db, &conn);
    }
    step(&db, &conn, "ROLLBACK");
    battery(&db, &conn);
}

#[test]
fn savepoints() {
    let (_dir, db, conn) = setup(3000);
    step(&db, &conn, "BEGIN");
    step(&db, &conn, "UPDATE t SET v = 1000 WHERE id = 1");
    step(&db, &conn, "DELETE FROM t WHERE g = 2");
    step(&db, &conn, "SAVEPOINT s");
    battery(&db, &conn);
    step(&db, &conn, "UPDATE t SET v = -1000 WHERE id = 2");
    step(&db, &conn, "DELETE FROM t WHERE g = 0");
    step(
        &db,
        &conn,
        "INSERT INTO t (id, g, v) VALUES (7001, 8, 8000)",
    );
    battery(&db, &conn);
    step(&db, &conn, "ROLLBACK TO s");
    battery(&db, &conn);
    step(&db, &conn, "RELEASE s");
    step(&db, &conn, "COMMIT");
    battery(&db, &conn);
}

#[test]
fn a_large_table_takes_the_batch_paths() {
    // enough rows for the parallel folds, and several segments
    let (_dir, db, conn) = setup(60_000);
    step(&db, &conn, "BEGIN");
    for sql in [
        "UPDATE t SET v = 1000 WHERE id = 12345",
        "UPDATE t SET g = 3 WHERE id < 7000",
        "DELETE FROM t WHERE id > 58000",
        "INSERT INTO t (id, g, v, f, s, b, ts, d) VALUES (80001, 1, 3, 0.5, 'q', TRUE, \
         '2024-07-07 07:07:07', '2024-07-07')",
    ] {
        step(&db, &conn, sql);
        battery(&db, &conn);
    }
    step(&db, &conn, "ROLLBACK");
    battery(&db, &conn);
}

#[test]
fn thousands_of_writes() {
    // three thousand buffered updates, then a buffered delete of a third of
    // the table: one key located per write per segment, still the batch path
    let (_dir, db, conn) = setup(3000);
    step(&db, &conn, "BEGIN");
    step(&db, &conn, "UPDATE t SET v = v + 1");
    battery(&db, &conn);
    step(&db, &conn, "DELETE FROM t WHERE v < 50");
    battery(&db, &conn);
    step(&db, &conn, "ROLLBACK");
}
