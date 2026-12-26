//! 🔴 0.18.8 regression — STDDEV / VARIANCE next to anything that makes the
//! query leave the positional aggregate paths.
//!
//! `eval_aggregate` had no arm for the two: it sent them to the compound
//! evaluator, whose walk hands every aggregate call straight back — the two
//! called each other until the stack ran out. The process aborted
//! (`SELECT STDDEV(x), 1 FROM t`, `… STDDEV(x) * 2 …`, `… STDDEV(x), 'a' …
//! GROUP BY g`).
//!
//! The same statements exposed two more: a compound aggregate next to an
//! unnamed item failed with `Column not found: expr_<n>` (`SELECT SUM(x) + 1,
//! 1 FROM t`), because the grouped paths named an unnamed expression by its
//! SQL text where every other path — and the docs — say `expr_<position>`
//! (`SELECT MAX(x), UPPER(g) FROM t` answered with a column `UPPER(g)`).

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE u (x INT)").unwrap();
    db.execute("INSERT INTO u VALUES (10), (20), (30)").unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g TEXT, x INT)")
        .unwrap();
    // a → 10, 20, 1;  b → 30, 5;  c → 7
    db.execute(
        "INSERT INTO t VALUES (1,'a',10), (2,'a',20), (3,'b',30), (4,'b',5), (5,'a',1), (6,'c',7)",
    )
    .unwrap();
    (dir, db)
}

fn result(db: &Database, sql: &str) -> QueryResult {
    db.execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"))
}

/// Numbers of a result. A NULL, and anything that is not a number (the text
/// group column, a text constant), is NaN: two NaNs compare equal here, and
/// the queries are written so that a NULL is only expected where one belongs.
fn numbers(db: &Database, sql: &str) -> Vec<Vec<f64>> {
    let null = f64::NAN;
    match result(db, sql) {
        QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Integer(i) => *i as f64,
                        Value::Float(f) => *f,
                        _ => null,
                    })
                    .collect()
            })
            .collect(),
        _ => panic!("{sql}: no rows"),
    }
}

fn columns(db: &Database, sql: &str) -> Vec<String> {
    match result(db, sql) {
        QueryResult::Select { columns, .. } => columns,
        _ => panic!("{sql}: no rows"),
    }
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-9 * b.abs().max(1.0)
}

fn assert_numbers(db: &Database, sql: &str, want: Vec<Vec<f64>>) {
    let got = numbers(db, sql);
    assert_eq!(got.len(), want.len(), "{sql}: {got:?}");
    for (g, w) in got.iter().zip(&want) {
        assert_eq!(g.len(), w.len(), "{sql}: {got:?}");
        for (gv, wv) in g.iter().zip(w) {
            assert!(
                (gv.is_nan() && wv.is_nan()) || (!gv.is_nan() && !wv.is_nan() && close(*gv, *wv)),
                "{sql}: {got:?}, expected {want:?}"
            );
        }
    }
}

#[test]
fn stddev_and_variance_next_to_a_constant() {
    let (_d, db) = setup();
    // 0.18.7: stack overflow, the process aborted
    assert_numbers(&db, "SELECT STDDEV(x), 1 FROM u", vec![vec![10.0, 1.0]]);
    assert_numbers(
        &db,
        "SELECT VARIANCE(x), 'a' FROM u",
        vec![vec![100.0, f64::NAN]],
    );
    assert_numbers(&db, "SELECT STDDEV(x) * 2, 1 FROM u", vec![vec![20.0, 1.0]]);
    assert_numbers(
        &db,
        "SELECT SUM(x) + STDDEV(x), 1 FROM u",
        vec![vec![70.0, 1.0]],
    );
    // grouped
    let want = [
        // a: 10, 20, 1 → sample variance 90.333…
        [9.504384952922168, 1.0],
        // b: 30, 5 → variance 312.5
        [17.67766952966369, 1.0],
        // c: one value
        [f64::NAN, 1.0],
    ];
    let mut got = numbers(&db, "SELECT g, STDDEV(x), 1 FROM t GROUP BY g ORDER BY g");
    // the group column is text: compare the two numeric columns only
    for row in got.iter_mut() {
        row.remove(0);
    }
    assert_eq!(got.len(), want.len());
    for (g, w) in got.iter().zip(&want) {
        for (gv, wv) in g.iter().zip(w) {
            assert!(
                (gv.is_nan() && wv.is_nan()) || (!gv.is_nan() && !wv.is_nan() && close(*gv, *wv)),
                "SELECT g, STDDEV(x), 1 … GROUP BY g: {got:?}"
            );
        }
    }
    // one value fewer than two: NULL, as on the positional path
    assert_numbers(
        &db,
        "SELECT STDDEV(x) FROM u WHERE x < 15",
        vec![vec![f64::NAN]],
    );
}

#[test]
fn a_compound_aggregate_next_to_an_unnamed_item() {
    let (_d, db) = setup();
    // 0.18.7: `Column not found: expr_0`
    assert_numbers(&db, "SELECT SUM(x) + 1, 1 FROM u", vec![vec![61.0, 1.0]]);
    assert_numbers(
        &db,
        "SELECT ABS(-SUM(x)), 'a' FROM u",
        vec![vec![60.0, f64::NAN]],
    );
    assert_numbers(
        &db,
        "SELECT g, SUM(x) * 1 AS k, 1 FROM t GROUP BY g ORDER BY g",
        vec![
            vec![f64::NAN, 31.0, 1.0],
            vec![f64::NAN, 35.0, 1.0],
            vec![f64::NAN, 7.0, 1.0],
        ],
    );
    assert_numbers(
        &db,
        "SELECT g, COUNT(*) + 1 AS k, NULL FROM t GROUP BY g ORDER BY g",
        vec![
            vec![f64::NAN, 4.0, f64::NAN],
            vec![f64::NAN, 3.0, f64::NAN],
            vec![f64::NAN, 2.0, f64::NAN],
        ],
    );
}

#[test]
fn an_unnamed_item_next_to_an_aggregate_is_named_by_its_position() {
    let (_d, db) = setup();
    assert_eq!(
        columns(&db, "SELECT g, SUM(x), 1 FROM t GROUP BY g"),
        vec!["g", "SUM(x)", "expr_2"]
    );
    assert_eq!(columns(&db, "SELECT 1 FROM t GROUP BY g"), vec!["expr_0"]);
    assert_eq!(
        columns(&db, "SELECT 'lit', 1 FROM u GROUP BY x"),
        vec!["expr_0", "expr_1"]
    );
    assert_eq!(
        columns(&db, "SELECT MAX(x), UPPER('a') FROM u"),
        vec!["MAX(x)", "expr_1"]
    );
    // an expression that is one of the GROUP BY keys keeps its SQL text — the
    // name HAVING / ORDER BY refer to it by; an expression around a key is not
    // a key
    assert_eq!(
        columns(&db, "SELECT x % 2, COUNT(*) FROM u GROUP BY x % 2"),
        vec!["x % 2", "COUNT(*)"]
    );
    assert_eq!(
        columns(&db, "SELECT x % 2 + 1, COUNT(*) FROM u GROUP BY x % 2"),
        vec!["expr_0", "COUNT(*)"]
    );
    // the same names with and without the GROUP BY
    assert_eq!(columns(&db, "SELECT 1, x FROM u"), vec!["expr_0", "x"]);
    assert_eq!(
        columns(&db, "SELECT 1, x FROM u GROUP BY x"),
        vec!["expr_0", "x"]
    );
}

#[test]
fn a_compound_aggregate_next_to_a_group_key_expression() {
    let (_d, db) = setup();
    // 0.18.7: `Column not found: expr_1` — the inner statement of the split
    // path named the key by its SQL text, the outer one looked for `expr_1`
    assert_eq!(
        columns(&db, "SELECT g, SUM(x) + 1, x % 2 FROM t GROUP BY g, x % 2"),
        vec!["g", "SUM(x) + 1", "x % 2"]
    );
    let mut got = numbers(&db, "SELECT g, x % 2, SUM(x) + 1 FROM t GROUP BY g, x % 2");
    for row in got.iter_mut() {
        row.remove(0); // the group column is text
    }
    assert_numbers(
        &db,
        "SELECT x % 2, SUM(x) + 1 FROM t GROUP BY x % 2 ORDER BY 1",
        vec![vec![0.0, 61.0], vec![1.0, 14.0]],
    );
    // a: 10, 20, 1; b: 30, 5; c: 7 — in key order (g, x % 2)
    let want = [[0.0, 31.0], [1.0, 2.0], [0.0, 31.0], [1.0, 6.0], [1.0, 8.0]];
    assert_eq!(got.len(), want.len(), "{got:?}");
    for (g, w) in got.iter().zip(&want) {
        for (gv, wv) in g.iter().zip(w) {
            assert!(close(*gv, *wv), "{got:?}");
        }
    }
}

#[test]
fn stddev_takes_one_argument() {
    let (_d, db) = setup();
    let e = db
        .execute("SELECT STDDEV(x, x) FROM u")
        .err()
        .expect("two arguments to STDDEV: an error");
    assert!(e.to_string().contains("STDDEV"), "{e}");
}
