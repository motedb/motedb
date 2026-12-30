//! 🔴 0.18.9 — a subquery where the rows are not those of one table: in the
//! `SELECT` list of a `GROUP BY`, in a `HAVING`, and in a `SELECT` list next
//! to a window function.
//!
//! ```sql
//! SELECT g, COUNT(*), (SELECT MAX(v) FROM b WHERE b.k = a.g) FROM a GROUP BY g;
//! SELECT g, COUNT(*) FROM a GROUP BY g
//!   HAVING (SELECT MAX(v) FROM b WHERE b.k = a.g) > 100;
//! SELECT id, (SELECT MAX(v) FROM b WHERE b.k = a.g) AS m,
//!        ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) FROM a;
//! ```
//!
//! Until now the first two failed the statement (`Non-aggregate expressions in
//! SELECT with GROUP BY must be in GROUP BY clause`, or `Subquery evaluation
//! must be done by executor`), and so did the third. The subquery runs per
//! group / per row now, its outer references bound to the group's row.
//!
//! Every statement is also run on SQLite; the rows must agree as sets (and in
//! order where the statement orders them).

use motedb::types::Value;
use motedb::{Database, QueryResult};

const SETUP: [&str; 2] = [
    "CREATE TABLE a (id INTEGER PRIMARY KEY, g INT, h INT)",
    "CREATE TABLE b (id INTEGER PRIMARY KEY, k INT, v INT)",
];
const ROWS_A: &str = "INSERT INTO a (id, g, h) VALUES (1, 1, 10), (2, 2, 20), (3, 1, 30), \
                      (4, NULL, 40), (5, 3, 50), (6, 2, 60)";
const ROWS_B: &str = "INSERT INTO b (id, k, v) VALUES (1, 1, 100), (2, 1, 101), (3, 2, 102), \
                      (4, NULL, 104)";
const CORR: &str = "(SELECT MAX(v) FROM b WHERE b.k = a.g)";

fn setup() -> (tempfile::TempDir, Database, rusqlite::Connection) {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP.iter().chain([&ROWS_A, &ROWS_B]) {
        db.execute(sql).unwrap();
        conn.execute_batch(sql).unwrap();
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
    let mut rs = st.query([]).unwrap();
    let mut out = Vec::new();
    while let Some(r) = rs.next().unwrap() {
        let mut cells = Vec::with_capacity(n);
        for i in 0..n {
            cells.push(match r.get_ref(i).unwrap() {
                ValueRef::Null => "NULL".into(),
                ValueRef::Integer(i) => i.to_string(),
                ValueRef::Real(f) => fmt(&Value::Float(f)),
                ValueRef::Text(t) => String::from_utf8_lossy(t).to_string(),
                ValueRef::Blob(b) => format!("{b:?}"),
            });
        }
        out.push(cells);
    }
    out
}

/// The rows must equal SQLite's as a set; when `ordered`, also in order.
fn same(db: &Database, conn: &rusqlite::Connection, sql: &str, ordered: bool) {
    let mut got = run(db, sql);
    let mut want = sqlite_rows(conn, sql);
    if !ordered {
        got.sort();
        want.sort();
    }
    assert_eq!(got, want, "{sql}");
}

#[test]
fn select_list_with_group_by() {
    let (_dir, db, conn) = setup();
    for sql in [
        format!("SELECT g, COUNT(*), {CORR} FROM a GROUP BY g"),
        format!("SELECT g, {CORR} AS m FROM a GROUP BY g ORDER BY g"),
        format!("SELECT {CORR} AS m, COUNT(*) FROM a GROUP BY a.g"),
        // next to an aggregate, in an expression, under a function
        "SELECT g, COUNT(*) + (SELECT COUNT(*) FROM b WHERE b.k = a.g) AS c FROM a GROUP BY g"
            .to_string(),
        format!("SELECT g, COUNT(*), {CORR} + 0 FROM a GROUP BY g"),
        format!("SELECT g, COALESCE({CORR}, -1) FROM a GROUP BY g"),
        format!("SELECT g, COUNT(*), {CORR} IS NULL FROM a GROUP BY g"),
        format!("SELECT g, ABS({CORR}) FROM a GROUP BY g ORDER BY 2, 1"),
        // EXISTS and IN
        "SELECT g, COUNT(*), EXISTS (SELECT 1 FROM b WHERE b.k = a.g) FROM a GROUP BY g".to_string(),
        "SELECT g, COUNT(*) FROM a GROUP BY g \
         HAVING EXISTS (SELECT 1 FROM b WHERE b.k = a.g AND b.v > 100)"
            .to_string(),
        // with WHERE, ORDER BY an alias of the subquery, LIMIT, DISTINCT
        format!("SELECT g, {CORR} AS m FROM a WHERE id < 5 GROUP BY g ORDER BY m, g"),
        format!("SELECT g, {CORR} AS m FROM a GROUP BY g ORDER BY g LIMIT 2"),
        format!("SELECT DISTINCT g, {CORR} FROM a ORDER BY g"),
        // a set operation: each branch on its own
        format!(
            "SELECT g, {CORR} AS m FROM a GROUP BY g \
             UNION SELECT g, NULL FROM a ORDER BY 1, 2"
        ),
        format!(
            "SELECT g, {CORR} AS m FROM a GROUP BY g \
             INTERSECT SELECT g, NULL FROM a ORDER BY 1"
        ),
        // a JOIN: the subquery over a third table, the outer reference to
        // one side of it
        "SELECT a.g, COUNT(*), (SELECT MAX(v) FROM b WHERE b.k = a.g) FROM a JOIN b ON a.id = b.id \
         GROUP BY a.g"
            .to_string(),
        "SELECT a.g, b.k, (SELECT MAX(h) FROM a AS x WHERE x.g = b.k) FROM a JOIN b ON a.id = b.id \
         GROUP BY a.g, b.k ORDER BY 1, 2"
            .to_string(),
        // an uncorrelated subquery in a grouped SELECT list
        "SELECT g, COUNT(*), (SELECT MAX(v) FROM b) FROM a GROUP BY g".to_string(),
    ] {
        same(&db, &conn, &sql, sql.contains("ORDER BY"));
    }
    // the values themselves
    assert_eq!(
        run(
            &db,
            &format!("SELECT g, COUNT(*), {CORR} FROM a GROUP BY g ORDER BY g")
        ),
        vec![
            vec!["NULL".to_string(), "1".into(), "NULL".into()],
            vec!["1".into(), "2".into(), "101".into()],
            vec!["2".into(), "2".into(), "102".into()],
            vec!["3".into(), "1".into(), "NULL".into()],
        ]
    );
}

#[test]
fn the_implicit_group_of_an_empty_input() {
    let (_dir, db, conn) = setup();
    // one row: COUNT(*) is 0 and the outer reference is NULL
    same(
        &db,
        &conn,
        &format!(
            "SELECT COUNT(*), {CORR} AS m, COUNT(*) + (SELECT COUNT(*) FROM b WHERE b.k = a.g) \
                  FROM a WHERE id > 1000"
        ),
        true,
    );
    same(
        &db,
        &conn,
        &format!("SELECT COUNT(*) FROM a WHERE id > 1000 HAVING {CORR} IS NULL"),
        true,
    );
    assert_eq!(
        run(
            &db,
            &format!("SELECT COUNT(*), {CORR} AS m FROM a WHERE id > 1000")
        ),
        vec![vec!["0".to_string(), "NULL".into()]]
    );
}

#[test]
fn having_with_a_subquery() {
    let (_dir, db, conn) = setup();
    for sql in [
        // the positional GROUP BY path: plain columns and aggregates in the
        // SELECT list
        format!("SELECT g, COUNT(*) FROM a GROUP BY g HAVING {CORR} > 100"),
        format!("SELECT g, COUNT(*) FROM a GROUP BY g HAVING {CORR} > 100 ORDER BY g"),
        format!("SELECT g, COUNT(*), MAX(h) FROM a GROUP BY g HAVING {CORR} >= COUNT(*)"),
        format!("SELECT g FROM a GROUP BY g HAVING {CORR} IS NULL ORDER BY g"),
        format!("SELECT g FROM a GROUP BY g HAVING {CORR} + 0 IS NOT NULL ORDER BY g"),
        "SELECT g, COUNT(*) FROM a GROUP BY g HAVING (SELECT COUNT(*) FROM b WHERE b.k = a.g) = 2 \
         ORDER BY g"
            .to_string(),
        "SELECT g, COUNT(*) FROM a GROUP BY g \
         HAVING EXISTS (SELECT 1 FROM b WHERE b.k = a.g AND b.v > 100) ORDER BY g"
            .to_string(),
        // the HAVING names a group key the SELECT list does not carry
        format!("SELECT COUNT(*) FROM a GROUP BY g HAVING {CORR} > 100"),
        // the materialized path: an expression item in the SELECT list
        format!("SELECT g, h * 2 AS d, COUNT(*) FROM a GROUP BY g HAVING {CORR} > 100"),
        format!("SELECT g, COUNT(*), MAX(h) FROM a GROUP BY g HAVING {CORR} > 100 ORDER BY g"),
        // with an aggregate in the same expression as the subquery
        "SELECT g, SUM(h) FROM a GROUP BY g HAVING COUNT(*) * 10 + \
         (SELECT COUNT(*) FROM b WHERE b.k = a.g) > 10"
            .to_string(),
        // an uncorrelated one
        "SELECT g, COUNT(*) FROM a GROUP BY g HAVING COUNT(*) > (SELECT COUNT(*) FROM b WHERE k = 2) \
         ORDER BY g"
            .to_string(),
        // every group dropped
        format!("SELECT g, COUNT(*) FROM a GROUP BY g HAVING {CORR} > 1000"),
    ] {
        same(&db, &conn, &sql, sql.contains("ORDER BY"));
    }
    assert_eq!(
        run(
            &db,
            &format!("SELECT g FROM a GROUP BY g HAVING {CORR} > 100 ORDER BY g")
        ),
        vec![vec!["1".to_string()], vec!["2".into()]]
    );
    assert_eq!(
        run(
            &db,
            &format!("SELECT g, COUNT(*) FROM a GROUP BY g HAVING {CORR} > 100 ORDER BY g")
        ),
        vec![
            vec!["1".to_string(), "2".into()],
            vec!["2".into(), "2".into()]
        ]
    );
}

#[test]
fn select_list_next_to_a_window_function() {
    let (_dir, db, conn) = setup();
    for sql in [
        format!(
            "SELECT id, {CORR} AS m, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn \
             FROM a ORDER BY id"
        ),
        format!("SELECT id, {CORR} AS m, SUM(h) OVER (PARTITION BY g) AS s FROM a ORDER BY id"),
        "SELECT id, (SELECT COUNT(*) FROM b WHERE b.k = a.g) + 1 AS p, \
         RANK() OVER (ORDER BY g) AS r FROM a ORDER BY id, p"
            .to_string(),
        // uncorrelated: resolved once
        "SELECT id, (SELECT MAX(v) FROM b) AS m, COUNT(*) OVER () AS n FROM a ORDER BY id"
            .to_string(),
        // EXISTS, COALESCE, and a subquery over the window's source
        "SELECT id, EXISTS (SELECT 1 FROM b WHERE b.k = a.g) AS e, \
         ROW_NUMBER() OVER (ORDER BY id DESC) AS rn FROM a ORDER BY id"
            .to_string(),
        "SELECT id, COALESCE((SELECT MAX(v) FROM b WHERE b.k = a.g), -1) AS m, \
         NTILE(2) OVER (ORDER BY id) AS t FROM a ORDER BY id"
            .to_string(),
        // with WHERE, DISTINCT and LIMIT
        format!(
            "SELECT DISTINCT g, {CORR} AS m, COUNT(*) OVER (PARTITION BY g) AS c \
             FROM a WHERE id < 6 ORDER BY g"
        ),
        format!(
            "SELECT id, {CORR} AS m, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn \
             FROM a WHERE id < 5 ORDER BY id LIMIT 3"
        ),
        // a JOIN as the source
        "SELECT a.id, (SELECT MAX(v) FROM b WHERE b.k = a.g) AS m, \
         ROW_NUMBER() OVER (PARTITION BY b.k ORDER BY a.id) AS rn \
         FROM a JOIN b ON a.id = b.id ORDER BY a.id"
            .to_string(),
    ] {
        same(&db, &conn, &sql, true);
    }
}

#[test]
fn window_over_group_by_with_a_subquery() {
    let (_dir, db, conn) = setup();
    for sql in [
        format!(
            "SELECT g, {CORR} AS m, RANK() OVER (ORDER BY g) AS r FROM a GROUP BY g ORDER BY g"
        ),
        format!(
            "SELECT g, COUNT(*) AS c, {CORR} AS m, SUM(COUNT(*)) OVER () AS t \
             FROM a GROUP BY g ORDER BY g"
        ),
        format!("SELECT g, {CORR} AS m, COUNT(*) FROM a GROUP BY g HAVING COUNT(*) > 0 ORDER BY g"),
    ] {
        same(&db, &conn, &sql, true);
    }
}

#[test]
fn inside_a_transaction() {
    let (_dir, db, conn) = setup();
    let stmts = [
        "BEGIN",
        "INSERT INTO b (id, k, v) VALUES (9, 3, 300)",
        "UPDATE b SET v = 1000 WHERE id = 1",
        "DELETE FROM a WHERE id = 2",
    ];
    for s in stmts {
        db.execute(s).unwrap();
        conn.execute_batch(s).unwrap();
    }
    for sql in [
        format!("SELECT g, COUNT(*), {CORR} FROM a GROUP BY g ORDER BY g"),
        format!("SELECT g, COUNT(*) FROM a GROUP BY g HAVING {CORR} > 100 ORDER BY g"),
        format!(
            "SELECT id, {CORR} AS m, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn \
             FROM a ORDER BY id"
        ),
    ] {
        same(&db, &conn, &sql, true);
    }
    db.execute("ROLLBACK").unwrap();
    conn.execute_batch("ROLLBACK").unwrap();
    same(
        &db,
        &conn,
        &format!("SELECT g, COUNT(*), {CORR} FROM a GROUP BY g ORDER BY g"),
        true,
    );
}

#[test]
fn an_error_inside_the_subquery_fails_the_statement() {
    let (_dir, db, _conn) = setup();
    for sql in [
        "SELECT g, COUNT(*), (SELECT MAX(v) FROM b WHERE b.nosuch = a.g) FROM a GROUP BY g",
        "SELECT g, COUNT(*) FROM a GROUP BY g HAVING (SELECT MAX(v) FROM b WHERE b.nosuch = a.g) > 1",
        "SELECT id, (SELECT MAX(v) FROM b WHERE b.nosuch = a.g), \
         ROW_NUMBER() OVER (ORDER BY id) FROM a",
    ] {
        let err = db.execute(sql).err().unwrap_or_else(|| panic!("{sql}"));
        assert!(
            err.to_string().contains("not found"),
            "{sql}: {err}"
        );
    }
}
