//! 🔴 0.18.8 regression — a JOIN that selects the same column twice.
//!
//! The join paths matched every item of the SELECT list to a column of the
//! joined row that no item before it had taken. A second item naming the same
//! qualified column found its column "taken" and settled for a column of the
//! other table with the same bare name: `SELECT c.k AS a, c.k AS b` answered
//! with `b.k` in `b`. Where the other table had no such column the statement
//! failed with "Column not found" — `SELECT c.v AS v1, c.v AS v2` on tables
//! where only `c` has `v`.
//!
//! It surfaced through `ORDER BY`: a key the SELECT list carries under another
//! name (`SELECT c.k AS kk … ORDER BY c.k NULLS LAST, c.id`) is handed to the
//! final sort as a hidden copy of the column — the second item naming `c.k`.

#[path = "common/mod.rs"]
mod common;
use common::*;
use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup(path: &std::path::Path) -> Database {
    let db = Database::create(path).unwrap();
    exec(&db, "CREATE TABLE b (id INT PRIMARY KEY, k INT, w INT)");
    for id in 0..9 {
        exec(
            &db,
            &format!("INSERT INTO b VALUES ({id}, {}, {id})", id % 3),
        );
    }
    exec(&db, "CREATE TABLE c (id INT PRIMARY KEY, k INT, v INT)");
    // k = 1, NULL, 0, 1, NULL, 2; v = 5 … 0
    exec(
        &db,
        "INSERT INTO c VALUES (0,1,5), (1,NULL,4), (2,0,3), (3,1,2), (4,NULL,1), (5,2,0)",
    );
    db
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap();
    let QueryResult::Select { rows, .. } = result else {
        panic!("{sql}: no rows");
    };
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Integer(i) => i.to_string(),
                    Value::Null => "NULL".to_string(),
                    other => panic!("{sql}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

#[test]
fn the_same_qualified_column_under_two_aliases() {
    let dir = TempDir::new().unwrap();
    let db = setup(dir.path());
    // c.v = b.w: c0↔b5, c1↔b4, c2↔b3, c3↔b2, c4↔b1, c5↔b0.
    let sql = "SELECT c.k AS a, c.k AS b FROM c JOIN b ON c.v = b.w ORDER BY c.id";
    assert_eq!(
        rows(&db, sql),
        vec![
            vec!["1", "1"],
            vec!["NULL", "NULL"],
            vec!["0", "0"],
            vec!["1", "1"],
            vec!["NULL", "NULL"],
            vec!["2", "2"],
        ],
        "{sql}"
    );
    // Before: with `c.k` taken, the second item went to `b.k` — b.k of
    // b5, b4, b3, b2, b1, b0 is 2, 1, 0, 2, 1, 0.
    let sql = "SELECT c.k AS a, c.k AS b FROM c JOIN b ON c.v = b.w ORDER BY c.id";
    assert_ne!(
        rows(&db, sql)
            .iter()
            .map(|r| r[1].as_str())
            .collect::<Vec<_>>(),
        vec!["2", "1", "0", "2", "1", "0"],
        "the second item must not read b.k"
    );
    // No column of the other table to fall back to: "Column not found: c.v".
    let sql = "SELECT c.v AS v1, c.v AS v2, b.w AS w FROM c JOIN b ON c.v = b.w ORDER BY c.v DESC";
    let got = rows(&db, sql);
    assert_eq!(
        got,
        (0..6)
            .rev()
            .map(|v| vec![v.to_string(), v.to_string(), v.to_string()])
            .collect::<Vec<_>>(),
        "{sql}"
    );
    // The column between two others, and without an alias on the first.
    let sql = "SELECT c.k, b.w AS w, c.k AS again FROM c JOIN b ON c.v = b.w ORDER BY c.id";
    assert_eq!(
        rows(&db, sql),
        vec![
            vec!["1", "5", "1"],
            vec!["NULL", "4", "NULL"],
            vec!["0", "3", "0"],
            vec!["1", "2", "1"],
            vec!["NULL", "1", "NULL"],
            vec!["2", "0", "2"],
        ],
        "{sql}"
    );
}

/// The hidden copy of an ORDER BY key that the SELECT list carries under
/// another name — where the two met.
#[test]
fn an_order_by_key_the_list_carries_under_an_alias() {
    let dir = TempDir::new().unwrap();
    let db = setup(dir.path());
    for (sql, want) in [
        // Sorted by c.k with the NULLs last, then by c.id: c2, c0, c3, c5.
        (
            "SELECT c.k AS kk FROM c JOIN b ON c.v = b.w ORDER BY c.k NULLS LAST, c.id LIMIT 2",
            vec![vec!["0"], vec!["1"]],
        ),
        (
            "SELECT c.k AS kk, c.id AS x FROM c JOIN b ON c.v = b.w ORDER BY c.k NULLS LAST, c.id",
            vec![
                vec!["0", "2"],
                vec!["1", "0"],
                vec!["1", "3"],
                vec!["2", "5"],
                vec!["NULL", "1"],
                vec!["NULL", "4"],
            ],
        ),
        (
            "SELECT c.k AS kk FROM c JOIN b ON c.v = b.w ORDER BY c.k DESC NULLS LAST, c.id LIMIT 3",
            vec![vec!["2"], vec!["1"], vec!["1"]],
        ),
        // DESC on the second key only.
        (
            "SELECT c.k AS kk, c.v AS vv FROM c JOIN b ON c.v = b.w ORDER BY c.k NULLS LAST, c.id DESC LIMIT 3",
            vec![vec!["0", "3"], vec!["1", "2"], vec!["1", "5"]],
        ),
    ] {
        assert_eq!(rows(&db, sql), want, "{sql}");
    }
}

/// Three tables: the multi-way path has the same matching.
#[test]
fn on_a_three_table_join() {
    let dir = TempDir::new().unwrap();
    let db = setup(dir.path());
    exec(&db, "CREATE TABLE d (id INT PRIMARY KEY, k INT, w INT)");
    exec(&db, "INSERT INTO d VALUES (0, 1, 5), (1, 0, 4), (2, 1, 3)");
    // c.k = b.k and b.w = d.w: c0 (k=1) with b4 (w=4), d1 (w=4); c2 (k=0) with b3
    // (w=3), d2 (w=3); c3 (k=1) with b7 (w=7)? — d has no w = 7: no row.
    let sql = "SELECT c.k AS a, c.k AS b, d.k AS c FROM c JOIN b ON c.k = b.k JOIN d ON b.w = d.w ORDER BY c.id, b.id";
    let got = rows(&db, sql);
    assert!(!got.is_empty(), "{sql}");
    assert!(got.iter().all(|r| r[0] == r[1]), "{sql}: {got:?}");
    let sql = "SELECT c.v AS v1, c.v AS v2, d.k AS k FROM c JOIN b ON c.k = b.k JOIN d ON b.w = d.w ORDER BY c.id, b.id";
    let got = rows(&db, sql);
    assert!(!got.is_empty(), "{sql}");
    assert!(got.iter().all(|r| r[0] == r[1]), "{sql}: {got:?}");
}
