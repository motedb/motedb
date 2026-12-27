//! 🔴 0.18.9 regression — `SELECT DISTINCT` next to a window function, a
//! table-qualified name in `PARTITION BY`, and `NTILE`.
//!
//! * `DISTINCT` was not applied on the window path at all: `SELECT DISTINCT
//!   g, RANK() OVER (PARTITION BY g ORDER BY x) …` returned every row of the
//!   table, duplicates included.
//! * `PARTITION BY t.g` — a column name with its table or alias — did not
//!   parse ("Expected RParen"); only a bare name did.
//! * `NTILE(n)` is listed in README among the window functions and was
//!   refused as unsupported.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE w (id INTEGER PRIMARY KEY, g INT, x INT, s TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO w VALUES (1, 1, 10, 'a'), (2, 1, 20, 'b'), (3, 2, 30, 'a'), \
         (4, 2, 20, 'b'), (5, NULL, NULL, NULL), (6, 1, 10, 'a'), (7, 2, 5, 'c')",
    )
    .unwrap();
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        Value::Bool(b) => b.to_string(),
        other => panic!("{other:?}"),
    }
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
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

fn columns(db: &Database, sql: &str) -> Vec<String> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { columns, .. } = result else {
        panic!("{sql}: no columns");
    };
    columns
}

#[test]
fn distinct_is_applied_after_the_window() {
    let (_d, db) = setup();
    // without DISTINCT: every row
    assert_eq!(
        rows(
            &db,
            "SELECT g, RANK() OVER (PARTITION BY g ORDER BY x) AS r FROM w ORDER BY g, r"
        ),
        vec![
            ["NULL", "1"],
            ["1", "1"],
            ["1", "1"],
            ["1", "3"],
            ["2", "1"],
            ["2", "2"],
            ["2", "3"]
        ]
    );
    // the window sees every row, DISTINCT the projected rows
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT g, RANK() OVER (PARTITION BY g ORDER BY x) AS r FROM w ORDER BY g, r"
        ),
        vec![
            ["NULL", "1"],
            ["1", "1"],
            ["1", "3"],
            ["2", "1"],
            ["2", "2"],
            ["2", "3"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT RANK() OVER (ORDER BY g) AS r FROM w ORDER BY r"
        ),
        vec![["1"], ["2"], ["5"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM \
             (SELECT DISTINCT g, RANK() OVER (PARTITION BY g ORDER BY x) AS r FROM w) q"
        ),
        vec![["6"]]
    );
    // an aggregate over the window, distinct over the groups
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT NTILE(1) OVER (ORDER BY g), COUNT(*) OVER () FROM w"
        ),
        vec![["1", "7"]]
    );
    // DISTINCT without a window is unchanged
    assert_eq!(
        rows(&db, "SELECT DISTINCT g FROM w ORDER BY g"),
        vec![["NULL"], ["1"], ["2"]]
    );
}

#[test]
fn distinct_with_limit_and_offset() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT g, RANK() OVER (PARTITION BY g ORDER BY x) AS r FROM w \
             ORDER BY g, r LIMIT 3 OFFSET 1"
        ),
        vec![["1", "1"], ["1", "3"], ["2", "1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT g, RANK() OVER (PARTITION BY g ORDER BY x) AS r FROM w \
             ORDER BY g DESC, r DESC LIMIT 2"
        ),
        vec![["2", "3"], ["2", "2"]]
    );
}

#[test]
fn partition_by_takes_a_qualified_name() {
    let (_d, db) = setup();
    let plain = rows(
        &db,
        "SELECT id, RANK() OVER (PARTITION BY g ORDER BY x) AS r FROM w ORDER BY id",
    );
    // g = 2: x = 30, 20, 5 — the ranks are 3, 2, 1
    assert_eq!(
        plain,
        vec![
            ["1", "1"],
            ["2", "3"],
            ["3", "3"],
            ["4", "2"],
            ["5", "1"],
            ["6", "1"],
            ["7", "1"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, RANK() OVER (PARTITION BY w.g ORDER BY w.x) AS r FROM w ORDER BY id"
        ),
        plain
    );
    // the alias of the table
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, RANK() OVER (PARTITION BY a.g ORDER BY a.x) AS r FROM w AS a ORDER BY a.id"
        ),
        plain
    );
    // several columns, each with its table
    assert_eq!(
        rows(
            &db,
            "SELECT id, DENSE_RANK() OVER (PARTITION BY w.g, w.s ORDER BY w.x) AS r FROM w ORDER BY id"
        ),
        rows(
            &db,
            "SELECT id, DENSE_RANK() OVER (PARTITION BY g, s ORDER BY x) AS r FROM w ORDER BY id"
        )
    );
    // mixed with an aggregate
    assert_eq!(
        rows(
            &db,
            "SELECT id, SUM(x) OVER (PARTITION BY w.g) AS s FROM w ORDER BY id"
        ),
        rows(
            &db,
            "SELECT id, SUM(x) OVER (PARTITION BY g) AS s FROM w ORDER BY id"
        )
    );
    // a column that does not exist: an error
    for sql in [
        "SELECT id, RANK() OVER (PARTITION BY w.nosuch ORDER BY x) FROM w",
        "SELECT id, RANK() OVER (PARTITION BY nosuch ORDER BY x) FROM w",
    ] {
        let err = db
            .execute(sql)
            .and_then(|r| r.materialize())
            .expect_err(sql);
        assert!(err.to_string().contains("not found"), "{sql}: {err}");
    }
}

#[test]
fn ntile_distributes_the_rows_of_a_partition() {
    let (_d, db) = setup();
    // order (x, id): 5 (NULL), 7, 1, 6, 2, 4, 3 — NULLs first
    assert_eq!(
        rows(
            &db,
            "SELECT id, NTILE(2) OVER (ORDER BY x, id) FROM w ORDER BY id"
        ),
        vec![
            ["1", "1"],
            ["2", "2"],
            ["3", "2"],
            ["4", "2"],
            ["5", "1"],
            ["6", "1"],
            ["7", "1"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, NTILE(3) OVER (ORDER BY x, id) FROM w ORDER BY id"
        ),
        vec![
            ["1", "1"],
            ["2", "2"],
            ["3", "3"],
            ["4", "3"],
            ["5", "1"],
            ["6", "2"],
            ["7", "1"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, NTILE(4) OVER (ORDER BY x, id) FROM w ORDER BY id"
        ),
        vec![
            ["1", "2"],
            ["2", "3"],
            ["3", "4"],
            ["4", "3"],
            ["5", "1"],
            ["6", "2"],
            ["7", "1"]
        ]
    );
    // at least as many buckets as rows: every row is in a bucket of its own
    for n in ["7", "10"] {
        let sql = format!("SELECT id, NTILE({n}) OVER (ORDER BY x, id) FROM w ORDER BY id");
        assert_eq!(
            rows(&db, &sql),
            vec![
                ["1", "3"],
                ["2", "5"],
                ["3", "7"],
                ["4", "6"],
                ["5", "1"],
                ["6", "4"],
                ["7", "2"]
            ]
        );
    }
    // per partition
    assert_eq!(
        rows(
            &db,
            "SELECT id, NTILE(2) OVER (PARTITION BY g ORDER BY x, id) FROM w ORDER BY id"
        ),
        vec![
            ["1", "1"],
            ["2", "2"],
            ["3", "2"],
            ["4", "1"],
            ["5", "1"],
            ["6", "1"],
            ["7", "1"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, NTILE(3) OVER (PARTITION BY g ORDER BY x, id) FROM w ORDER BY id"
        ),
        vec![
            ["1", "1"],
            ["2", "3"],
            ["3", "3"],
            ["4", "2"],
            ["5", "1"],
            ["6", "2"],
            ["7", "1"]
        ]
    );
    // without ORDER BY the rows come in table order
    assert_eq!(
        rows(&db, "SELECT id, NTILE(2) OVER () FROM w ORDER BY id"),
        vec![
            ["1", "1"],
            ["2", "1"],
            ["3", "1"],
            ["4", "1"],
            ["5", "2"],
            ["6", "2"],
            ["7", "2"]
        ]
    );
}

#[test]
fn ntile_in_an_expression_and_under_a_name() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT id, NTILE(2) OVER (ORDER BY x, id) * 10 AS b FROM w ORDER BY id"
        ),
        vec![
            ["1", "10"],
            ["2", "20"],
            ["3", "20"],
            ["4", "20"],
            ["5", "10"],
            ["6", "10"],
            ["7", "10"]
        ]
    );
    // the upper bucket: rows 2, 4, 3 in the order of the window
    assert_eq!(
        rows(
            &db,
            "SELECT id, NTILE(2) OVER (ORDER BY x, id) AS b FROM w ORDER BY b DESC, id"
        ),
        // the bucket goes in front of the row it was computed on
        vec![
            ["2", "2"],
            ["3", "2"],
            ["4", "2"],
            ["1", "1"],
            ["5", "1"],
            ["6", "1"],
            ["7", "1"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT b, COUNT(*) FROM \
             (SELECT id, NTILE(2) OVER (ORDER BY x, id) AS b FROM w) q GROUP BY b ORDER BY b"
        ),
        vec![["1", "4"], ["2", "3"]]
    );
    // the name of the column is the SQL text, like every other window function
    assert_eq!(
        columns(&db, "SELECT NTILE(2) OVER (ORDER BY x) FROM w"),
        vec!["NTILE(2) OVER (ORDER BY x)"]
    );
}

#[test]
fn ntile_needs_a_positive_integer() {
    let (_d, db) = setup();
    for sql in [
        "SELECT id, NTILE(0) OVER (ORDER BY x) FROM w",
        "SELECT id, NTILE(-1) OVER (ORDER BY x) FROM w",
    ] {
        let err = db
            .execute(sql)
            .and_then(|r| r.materialize())
            .expect_err(sql);
        assert!(err.to_string().contains("NTILE"), "{sql}: {err}");
    }
    // a whole number written as a float is the number
    assert_eq!(
        rows(
            &db,
            "SELECT NTILE(2.0) OVER (ORDER BY id) FROM w ORDER BY id"
        ),
        vec![["1"], ["1"], ["1"], ["1"], ["2"], ["2"], ["2"]]
    );
}
