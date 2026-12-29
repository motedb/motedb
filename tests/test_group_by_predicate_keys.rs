//! 🔴 0.18.9 regression — `GROUP BY` on a predicate key: `g IS [NOT] NULL`,
//! `g [NOT] BETWEEN … AND …`, `g [NOT] IN (…)`, `s [NOT] LIKE …`.
//!
//! Faults of 0.18.8:
//!
//! * The parser read a GROUP BY item as a column name and only continued
//!   into an expression on an operator or a literal. `GROUP BY g IS NULL`
//!   ended the item after `g`, and the rest of the statement was rejected:
//!   "Multiple statements are not supported; unexpected input after
//!   statement".
//! * Through the ordinal (`GROUP BY 1`) the key grouped correctly, but its
//!   SELECT item was refused — "Non-aggregate expressions in SELECT with
//!   GROUP BY must be in GROUP BY clause": the canonical name of a predicate
//!   was its Debug form, which never matched the item.
//!
//! Every statement here is also run on SQLite; the rows must agree.

use motedb::types::Value;
use motedb::{Database, QueryResult};

const CREATE: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, g INT, s TEXT, v INT)";
const ROWS: &str = "INSERT INTO t (id, g, s, v) VALUES (1, 1, 'a', 10), (2, 2, 'ab', 20), \
                    (3, NULL, 'b', 30), (4, 3, 'ac', 40), (5, NULL, NULL, 50), \
                    (6, 2, 'b', 60), (7, 1, 'a', 70)";

fn setup() -> (tempfile::TempDir, Database, rusqlite::Connection) {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute(CREATE).unwrap();
    db.execute(ROWS).unwrap();
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(CREATE).unwrap();
    conn.execute_batch(ROWS).unwrap();
    (dir, db, conn)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format!("{f:?}"),
        // SQLite has no boolean type: a predicate is 0 / 1 there
        Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        other => panic!("{other:?}"),
    }
}

/// Expected rows, written as string literals.
fn grid(spec: &[&[&str]]) -> Vec<Vec<String>> {
    spec.iter()
        .map(|r| r.iter().map(|c| c.to_string()).collect())
        .collect()
}

/// (column names, rows) of a statement that must run.
fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { columns, rows } = result else {
        panic!("{sql}: no rows");
    };
    let out = rows.iter().map(|r| r.iter().map(fmt).collect()).collect();
    (columns, out)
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
                ValueRef::Real(f) => format!("{f:?}"),
                ValueRef::Text(t) => String::from_utf8_lossy(t).to_string(),
                ValueRef::Blob(b) => format!("{b:?}"),
            });
        }
        out.push(cells);
    }
    out
}

/// Every statement must run on MoteDB and return exactly SQLite's rows.
fn same_as_sqlite(db: &Database, conn: &rusqlite::Connection, sql: &str) {
    let (_, got) = run(db, sql);
    let want = sqlite_rows(conn, sql);
    assert_eq!(got, want, "{sql}");
}

const KEYS: &[(&str, &[&[&str]])] = &[
    // (key expression, the rows of `SELECT <key>, COUNT(*) … GROUP BY <key> ORDER BY 1`)
    ("g IS NULL", &[&["0", "5"], &["1", "2"]]),
    ("g IS NOT NULL", &[&["0", "2"], &["1", "5"]]),
    (
        "g BETWEEN 1 AND 2",
        &[&["NULL", "2"], &["0", "1"], &["1", "4"]],
    ),
    (
        "g NOT BETWEEN 1 AND 2",
        &[&["NULL", "2"], &["0", "4"], &["1", "1"]],
    ),
    ("g IN (1, 3)", &[&["NULL", "2"], &["0", "2"], &["1", "3"]]),
    (
        "g NOT IN (1, 3)",
        &[&["NULL", "2"], &["0", "3"], &["1", "2"]],
    ),
    ("s LIKE 'a%'", &[&["NULL", "1"], &["0", "2"], &["1", "4"]]),
    (
        "s NOT LIKE 'a%'",
        &[&["NULL", "1"], &["0", "4"], &["1", "2"]],
    ),
];

#[test]
fn predicate_keys_parse_group_and_name_their_column() {
    let (_dir, db, conn) = setup();
    for (key, want) in KEYS {
        let sql = format!("SELECT {key}, COUNT(*) FROM t GROUP BY {key} ORDER BY 1");
        let (columns, rows) = run(&db, &sql);
        assert_eq!(
            columns,
            vec![key.to_string(), "COUNT(*)".to_string()],
            "{sql}"
        );
        assert_eq!(rows, grid(want), "{sql}");
        assert_eq!(rows, sqlite_rows(&conn, &sql), "{sql}");
    }
}

#[test]
fn key_with_aggregates_of_the_group() {
    let (_dir, db, conn) = setup();
    let sql = "SELECT g IS NOT NULL, COUNT(*), SUM(v), MIN(v), MAX(v), AVG(v) \
               FROM t GROUP BY g IS NOT NULL ORDER BY 1";
    assert_eq!(
        run(&db, sql).1,
        grid(&[
            &["0", "2", "80", "30", "50", "40.0"],
            &["1", "5", "200", "10", "70", "40.0"]
        ])
    );
    let sql = "SELECT g IN (1, 2), MAX(v) FROM t GROUP BY g IN (1, 2) ORDER BY 2";
    assert_eq!(
        run(&db, sql).1,
        grid(&[&["0", "40"], &["NULL", "50"], &["1", "70"]])
    );
    let sql = "SELECT s LIKE 'a%', COUNT(DISTINCT g) FROM t GROUP BY s LIKE 'a%' ORDER BY 1";
    same_as_sqlite(&db, &conn, sql);
}

#[test]
fn key_through_an_alias_an_ordinal_and_having() {
    let (_dir, db, conn) = setup();
    // alias in the SELECT list, ORDER BY the alias
    let sql = "SELECT g IS NULL AS k, COUNT(*) FROM t GROUP BY g IS NULL ORDER BY k";
    let (columns, rows) = run(&db, sql);
    assert_eq!(columns, vec!["k".to_string(), "COUNT(*)".to_string()]);
    assert_eq!(rows, vec![vec!["0", "5"], vec!["1", "2"]]);
    // ordinal
    let sql = "SELECT g BETWEEN 1 AND 2, COUNT(*) FROM t GROUP BY 1 ORDER BY 1";
    assert_eq!(run(&db, sql).0, vec!["g BETWEEN 1 AND 2", "COUNT(*)"]);
    assert_eq!(run(&db, sql).1.len(), 3);
    // HAVING on the key and on an aggregate
    let sql = "SELECT g IS NULL, COUNT(*) FROM t GROUP BY g IS NULL HAVING g IS NULL ORDER BY 1";
    assert_eq!(run(&db, sql).1, vec![vec!["1", "2"]]);
    let sql = "SELECT g IN (1, 3), COUNT(*) FROM t GROUP BY g IN (1, 3) \
               HAVING COUNT(*) > 2 ORDER BY 1";
    assert_eq!(run(&db, sql).1, vec![vec!["1", "3"]]);
    // ORDER BY an aggregate, key with a WHERE
    let sql = "SELECT g IS NULL, COUNT(*) FROM t WHERE v > 15 GROUP BY g IS NULL \
               ORDER BY COUNT(*) DESC";
    assert_eq!(run(&db, sql).1, vec![vec!["0", "4"], vec!["1", "2"]]);
    let sql = "SELECT s NOT LIKE 'a%', COUNT(*) FROM t GROUP BY s NOT LIKE 'a%' \
               ORDER BY 1 DESC LIMIT 2";
    assert_eq!(run(&db, sql).1, vec![vec!["1", "2"], vec!["0", "4"]]);
    // the key projected alone, and not projected at all
    let sql = "SELECT g IS NULL FROM t GROUP BY g IS NULL ORDER BY 1";
    assert_eq!(run(&db, sql).1, vec![vec!["0"], vec!["1"]]);
    let sql = "SELECT COUNT(*) FROM t GROUP BY g IS NULL ORDER BY 1";
    assert_eq!(run(&db, sql).1, vec![vec!["2"], vec!["5"]]);
    for sql in [
        "SELECT g IS NULL AS k, COUNT(*) FROM t GROUP BY g IS NULL ORDER BY k",
        "SELECT g BETWEEN 1 AND 2, COUNT(*) FROM t GROUP BY 1 ORDER BY 1",
        "SELECT g IS NULL, COUNT(*) FROM t GROUP BY g IS NULL HAVING g IS NULL ORDER BY 1",
        "SELECT g IN (1, 3), COUNT(*) FROM t GROUP BY g IN (1, 3) HAVING COUNT(*) > 2 ORDER BY 1",
        "SELECT g IS NULL, COUNT(*) FROM t WHERE v > 15 GROUP BY g IS NULL ORDER BY COUNT(*) DESC",
        "SELECT s NOT LIKE 'a%', COUNT(*) FROM t GROUP BY s NOT LIKE 'a%' ORDER BY 1 DESC LIMIT 2",
    ] {
        same_as_sqlite(&db, &conn, sql);
    }
}

#[test]
fn several_keys_mixed_with_columns() {
    let (_dir, db, conn) = setup();
    let sql = "SELECT g IS NULL, g IN (1, 2), COUNT(*) FROM t \
               GROUP BY g IS NULL, g IN (1, 2) ORDER BY 1, 2";
    assert_eq!(
        run(&db, sql).1,
        grid(&[&["0", "0", "1"], &["0", "1", "4"], &["1", "NULL", "2"]])
    );
    let sql = "SELECT s IS NOT NULL, g IN (2, 3), COUNT(*) FROM t \
               GROUP BY s IS NOT NULL, g IN (2, 3) ORDER BY 1, 2";
    assert_eq!(
        run(&db, sql).1,
        grid(&[
            &["0", "NULL", "1"],
            &["1", "NULL", "1"],
            &["1", "0", "2"],
            &["1", "1", "3"]
        ])
    );
    let sql = "SELECT s, g BETWEEN 1 AND 2, SUM(v) FROM t GROUP BY s, g BETWEEN 1 AND 2 \
               ORDER BY 1, 2";
    same_as_sqlite(&db, &conn, sql);
    assert_eq!(run(&db, sql).1.len(), 6);
}

#[test]
fn key_after_writes_and_in_a_transaction() {
    // the key survives UPDATE / DELETE inside a transaction (the overlay
    // route) and after COMMIT
    let (_dir, db, conn) = setup();
    let dml = [
        "BEGIN",
        "UPDATE t SET g = NULL WHERE id = 1",
        "DELETE FROM t WHERE id = 3",
    ];
    for sql in dml {
        db.execute(sql).unwrap();
        conn.execute_batch(sql).unwrap();
    }
    // g of id 1 becomes NULL, id 3 is gone: NULL for 1 and 5, 2 / 3 / 2 / 1 for the rest
    let sql = "SELECT g IS NULL, COUNT(*) FROM t GROUP BY g IS NULL ORDER BY 1";
    assert_eq!(run(&db, sql).1, vec![vec!["0", "4"], vec!["1", "2"]]);
    assert_eq!(run(&db, sql).1, sqlite_rows(&conn, sql));
    let sql = "SELECT g IN (2, 3), COUNT(*) FROM t GROUP BY g IN (2, 3) ORDER BY 1";
    assert_eq!(
        run(&db, sql).1,
        vec![vec!["NULL", "2"], vec!["0", "1"], vec!["1", "3"]]
    );
    assert_eq!(run(&db, sql).1, sqlite_rows(&conn, sql));
    db.execute("COMMIT").unwrap();
    conn.execute_batch("COMMIT").unwrap();
    assert_eq!(
        run(&db, sql).1,
        vec![vec!["NULL", "2"], vec!["0", "1"], vec!["1", "3"]]
    );
    assert_eq!(run(&db, sql).1, sqlite_rows(&conn, sql));
}

#[test]
fn key_on_the_write_buffer_without_a_checkpoint() {
    // same statements on a table that never left the write buffer
    let (_dir, db, conn) = setup();
    let sql = "INSERT INTO t (id, g, s, v) VALUES (8, 4, 'ad', 80), (9, NULL, 'b', 90)";
    db.execute(sql).unwrap();
    conn.execute_batch(sql).unwrap();
    for (key, _) in KEYS {
        let sql = format!("SELECT {key}, COUNT(*) FROM t GROUP BY {key} ORDER BY 1");
        assert_eq!(
            run(&db, &sql).0,
            vec![key.to_string(), "COUNT(*)".to_string()]
        );
        same_as_sqlite(&db, &conn, &sql);
    }
}
