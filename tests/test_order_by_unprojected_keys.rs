//! 🔴 0.18.8 regression — ORDER BY keys the SELECT list does not carry.
//!
//! With an explicit `NULLS FIRST` / `NULLS LAST` that differs from the default
//! the executor sorts the projected rows once more at the boundary, with a
//! comparator that sees the output columns only. A key that is not among them
//! was NULL on every row, and the rows were ordered by the remaining keys
//! alone: `SELECT id FROM t ORDER BY a ASC NULLS LAST, id` came back in table
//! order, on a plain table, a join and a derived table alike, and `LIMIT` /
//! `OFFSET` then cut the wrong rows. A window function in the query made the
//! same statement an error ("Window functions must be evaluated by executor").
//!
//! A column that does not exist in `ORDER BY` was ignored without a word, and
//! a key that holds both numbers and text (`COALESCE(a, 'x')`) did not sort at
//! all: the comparator called the two types equal.

#[path = "common/mod.rs"]
mod common;
use common::*;
use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

/// `(id, a, e)`.
const T: [(i64, Option<i64>, i64); 6] = [
    (1, Some(5), 2),
    (2, None, 1),
    (3, Some(-1), 2),
    (4, Some(5), 1),
    (5, None, 2),
    (6, Some(0), 1),
];

/// `id` of `u`.
const U: [(i64, Option<i64>); 6] = [
    (1, Some(30)),
    (2, Some(10)),
    (3, Some(20)),
    (4, None),
    (5, Some(50)),
    (6, Some(40)),
];

fn database(path: &std::path::Path) -> Database {
    let db = Database::create(path).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, a INT, e INT)");
    exec(
        &db,
        &format!(
            "INSERT INTO t VALUES {}",
            T.iter()
                .map(|(id, a, e)| format!(
                    "({id}, {}, {e})",
                    a.map(|a| a.to_string())
                        .unwrap_or_else(|| "NULL".to_string())
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    );
    exec(&db, "CREATE TABLE u (id INT PRIMARY KEY, v INT)");
    exec(
        &db,
        &format!(
            "INSERT INTO u VALUES {}",
            U.iter()
                .map(|(id, v)| format!(
                    "({id}, {})",
                    v.map(|v| v.to_string())
                        .unwrap_or_else(|| "NULL".to_string())
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    );
    db
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    match db.execute(sql).unwrap().materialize().unwrap() {
        motedb::QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Integer(i) => i.to_string(),
                        Value::Text(s) => s.to_string(),
                        Value::Float(f) if f.fract() == 0.0 => format!("{f:.1}"),
                        Value::Float(f) => f.to_string(),
                        Value::Null => "NULL".to_string(),
                        other => panic!("{other:?}"),
                    })
                    .collect()
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn ids(db: &Database, sql: &str, want: &[i64]) {
    let got: Vec<String> = rows(db, sql).iter().map(|r| r[0].clone()).collect();
    let want: Vec<String> = want.iter().map(|i| i.to_string()).collect();
    assert_eq!(got, want, "{sql}");
}

#[test]
fn explicit_nulls_with_a_key_that_is_not_selected() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    ids(
        &db,
        "SELECT id FROM t ORDER BY a ASC NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    ids(
        &db,
        "SELECT id FROM t ORDER BY a ASC NULLS FIRST, id",
        &[2, 5, 3, 6, 1, 4],
    );
    ids(
        &db,
        "SELECT id FROM t ORDER BY a DESC NULLS FIRST, id",
        &[2, 5, 1, 4, 6, 3],
    );
    ids(
        &db,
        "SELECT id FROM t ORDER BY a DESC NULLS LAST, id DESC",
        &[4, 1, 6, 3, 5, 2],
    );
    // A column without NULLs, so the clause changes nothing — it used to drop the key anyway.
    ids(
        &db,
        "SELECT id FROM t ORDER BY e DESC NULLS FIRST, id DESC",
        &[5, 3, 1, 6, 4, 2],
    );
    ids(
        &db,
        "SELECT id FROM t ORDER BY e DESC NULLS FIRST, id DESC LIMIT 3 OFFSET 1",
        &[3, 1, 6],
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, a FROM t ORDER BY e DESC NULLS FIRST, id DESC"
        ),
        texts(&[
            &["5", "NULL"],
            &["3", "-1"],
            &["1", "5"],
            &["6", "0"],
            &["4", "5"],
            &["2", "NULL"],
        ])
    );
    ids(
        &db,
        "SELECT id FROM t WHERE e > 0 ORDER BY a ASC NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    // An expression over a column that is not selected.
    ids(
        &db,
        "SELECT id FROM t WHERE a IS NOT NULL ORDER BY a * 2 NULLS LAST, id",
        &[3, 6, 1, 4],
    );
    // The clause on the second key only.
    ids(
        &db,
        "SELECT id FROM t ORDER BY a, id NULLS LAST",
        &[2, 5, 3, 6, 1, 4],
    );
}

#[test]
fn explicit_nulls_on_a_join_a_derived_table_and_grouped_rows() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    ids(
        &db,
        "SELECT a.id FROM t a JOIN u b ON a.id = b.id ORDER BY b.v NULLS LAST, a.id",
        &[2, 3, 1, 6, 5, 4],
    );
    ids(
        &db,
        "SELECT a.id FROM t a JOIN u b ON a.id = b.id ORDER BY b.v DESC NULLS FIRST, a.id",
        &[4, 5, 6, 1, 3, 2],
    );
    ids(
        &db,
        "SELECT id FROM (SELECT id, a, e FROM t) s ORDER BY a NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    // The aggregate the rows are ordered by is not selected either.
    let got = rows(
        &db,
        "SELECT a FROM t GROUP BY a ORDER BY COUNT(*) DESC NULLS LAST, a",
    );
    assert_eq!(got, texts(&[&["NULL"], &["5"], &["-1"], &["0"]]));
}

#[test]
fn window_function_with_explicit_nulls() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    ids(
        &db,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY a) AS rn FROM t ORDER BY e DESC NULLS FIRST, id",
        &[1, 3, 5, 2, 4, 6],
    );
    ids(
        &db,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY a) AS rn FROM t ORDER BY id DESC NULLS FIRST",
        &[6, 5, 4, 3, 2, 1],
    );
}

#[test]
fn a_column_that_is_not_there_is_an_error() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    for sql in [
        "SELECT id FROM t ORDER BY nosuch DESC, id",
        "SELECT id, a FROM t ORDER BY nosuch",
        "SELECT id FROM t ORDER BY a, nosuch",
        "SELECT id FROM t WHERE e = 1 ORDER BY nosuch DESC NULLS FIRST, id",
        "SELECT id FROM t ORDER BY nosuch DESC NULLS LAST, id",
    ] {
        let err = db
            .execute(sql)
            .err()
            .unwrap_or_else(|| panic!("{sql}: a column that is not there was ignored"));
        assert!(
            err.to_string().to_lowercase().contains("not found"),
            "{sql}: {err}"
        );
    }
}

#[test]
fn numbers_and_text_in_one_key_still_sort() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    // Numbers first, in order; then the texts.
    ids(
        &db,
        "SELECT id, COALESCE(a, 'x') AS v FROM t ORDER BY v, id",
        &[3, 6, 1, 4, 2, 5],
    );
    ids(
        &db,
        "SELECT id, COALESCE(a, 'x') AS v FROM t ORDER BY v DESC, id DESC",
        &[5, 2, 4, 1, 6, 3],
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT COALESCE(a, 'x') AS v FROM t ORDER BY v"
        ),
        texts(&[&["-1"], &["0"], &["5"], &["x"]])
    );
}

/// What was right before stays right.
#[test]
fn guards() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    // The key is selected.
    ids(
        &db,
        "SELECT id, e FROM t ORDER BY e DESC NULLS FIRST, id DESC",
        &[5, 3, 1, 6, 4, 2],
    );
    assert_eq!(
        rows(&db, "SELECT * FROM t ORDER BY e DESC NULLS FIRST, id DESC")
            .iter()
            .map(|r| r[0].clone())
            .collect::<Vec<_>>(),
        vec!["5", "3", "1", "6", "4", "2"]
    );
    // The clause is the default for the direction: no second sort was needed.
    ids(
        &db,
        "SELECT id FROM t ORDER BY a DESC NULLS LAST, id",
        &[1, 4, 6, 3, 2, 5],
    );
    ids(
        &db,
        "SELECT id FROM t ORDER BY a ASC NULLS FIRST, id",
        &[2, 5, 3, 6, 1, 4],
    );
    // No clause at all.
    ids(&db, "SELECT id FROM t ORDER BY a, id", &[2, 5, 3, 6, 1, 4]);
    // One key, an alias, an ordinal.
    ids(
        &db,
        "SELECT id FROM t ORDER BY a ASC NULLS LAST",
        &[3, 6, 1, 4, 2, 5],
    );
    ids(
        &db,
        "SELECT id, a AS x FROM t ORDER BY x NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    ids(
        &db,
        "SELECT id FROM t ORDER BY 1 DESC NULLS FIRST",
        &[6, 5, 4, 3, 2, 1],
    );
    // An expression over a column that is not there was an error already.
    assert!(db
        .execute("SELECT id FROM t ORDER BY a + nosuch, id")
        .is_err());
}

/// The message a statement fails with.
fn error(db: &Database, sql: &str) -> String {
    let err = db
        .execute(sql)
        .err()
        .unwrap_or_else(|| panic!("{sql}: it did not fail"))
        .to_string();
    assert!(!err.is_empty(), "{sql}");
    err
}

fn texts(table: &[&[&str]]) -> Vec<Vec<String>> {
    table
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect()
}

/// An alias of the SELECT list inside an expression of ORDER BY. Only the
/// second sort of an explicit NULLS FIRST / LAST clause looked at the output
/// columns; every other path evaluated the expression on the table's row,
/// where the alias is nothing — NULL on every row, the rows in the order they
/// came, with no word. The same for an expression over a column the list
/// carries under another name (`a AS x` with `ORDER BY a * 2`).
#[test]
fn an_alias_inside_an_order_by_expression() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    ids(
        &db,
        "SELECT id, a AS x FROM t ORDER BY x + 1, id",
        &[2, 5, 3, 6, 1, 4],
    );
    ids(
        &db,
        "SELECT id, a AS x FROM t ORDER BY x + 1 NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    ids(
        &db,
        "SELECT id, a AS x FROM t ORDER BY x * 2 DESC NULLS FIRST, id DESC",
        &[5, 2, 4, 1, 6, 3],
    );
    ids(
        &db,
        "SELECT id, a AS x FROM t ORDER BY a * 2 DESC NULLS FIRST, id DESC",
        &[5, 2, 4, 1, 6, 3],
    );
    ids(
        &db,
        "SELECT id, a AS x FROM t ORDER BY a NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    ids(
        &db,
        "SELECT t.id, t.a AS x FROM t ORDER BY a NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    // An alias of an expression.
    ids(
        &db,
        "SELECT id, a * 2 AS y FROM t ORDER BY y + 1, id",
        &[2, 5, 3, 6, 1, 4],
    );
    ids(
        &db,
        "SELECT id, a * 2 AS y FROM t ORDER BY y + 1 NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    ids(
        &db,
        "SELECT id, ABS(a) AS d FROM t ORDER BY d + 1 NULLS LAST, id",
        &[6, 3, 1, 4, 2, 5],
    );
    // A name that is a column of the table stays that column inside an
    // expression, as in SQLite — the alias goes by the wayside.
    ids(
        &db,
        "SELECT id, id AS a, a FROM t ORDER BY a + 1, id",
        &[2, 5, 3, 6, 1, 4],
    );
    // The alias of an aggregate.
    ids(
        &db,
        "SELECT e, SUM(a) AS s FROM t GROUP BY e ORDER BY s + 1 NULLS LAST, e",
        &[2, 1],
    );
    // A join and a derived table.
    ids(
        &db,
        "SELECT a.id, b.v AS y FROM t a JOIN u b ON a.id = b.id ORDER BY y * 2 NULLS LAST, a.id",
        &[2, 3, 1, 6, 5, 4],
    );
    ids(
        &db,
        "SELECT id FROM (SELECT id, a AS q, e FROM t) s ORDER BY q + 1 NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
    // Without a FROM the alias is all there is.
    ids(
        &db,
        "SELECT 3 AS n, 1 AS id UNION ALL SELECT 1, 2 ORDER BY n * 2 DESC",
        // The first column is `n`.
        &[3, 1],
    );
}

/// An expression key of ORDER BY in a query with a window function — `ORDER
/// BY id * -1`, `ORDER BY rn + 1` — was NULL on every row: the key was
/// dropped without a word.
#[test]
fn an_expression_key_next_to_a_window_function() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    ids(
        &db,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY a, id) AS rn FROM t ORDER BY id * -1",
        &[6, 5, 4, 3, 2, 1],
    );
    ids(
        &db,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY a, id) AS rn FROM t ORDER BY rn * 10 + id DESC NULLS LAST LIMIT 3",
        &[4, 1, 6],
    );
    ids(
        &db,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY a, id) AS rn FROM t ORDER BY a * 2 NULLS LAST, id",
        &[3, 6, 1, 4, 2, 5],
    );
}

/// A column that is not there, inside an expression; an ORDER BY position
/// that points past the SELECT list. Both were dropped without a word.
#[test]
fn a_column_that_is_not_there_inside_an_expression_and_a_position_past_the_list() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    for sql in [
        "SELECT id FROM t ORDER BY nosuch * 2 NULLS LAST, id",
        "SELECT id FROM t ORDER BY ABS(nosuch), id",
        "SELECT id, a AS x FROM t ORDER BY x + nosuch, id",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY a) AS rn FROM t ORDER BY nosuch + 1, id",
        "SELECT id FROM t UNION SELECT id FROM u ORDER BY nosuch + 1",
    ] {
        let err = error(&db, sql);
        assert!(err.to_lowercase().contains("not found"), "{sql}: {err}");
    }
    for sql in [
        "SELECT id FROM t ORDER BY 2",
        "SELECT id, a FROM t ORDER BY 3 DESC",
        "SELECT * FROM t ORDER BY 4",
        "SELECT id FROM t ORDER BY 0",
        "SELECT id FROM t GROUP BY e ORDER BY 2, e",
        "SELECT id FROM t UNION SELECT id FROM u ORDER BY 3",
    ] {
        let err = error(&db, sql);
        assert!(
            err.contains("ORDER BY") && (err.contains("SELECT list") || err.contains("result")),
            "{sql}: {err}"
        );
    }
    // In range.
    ids(
        &db,
        "SELECT * FROM t ORDER BY 3 DESC NULLS FIRST, 1 DESC",
        &[5, 3, 1, 6, 4, 2],
    );
    ids(
        &db,
        "SELECT id FROM t UNION SELECT id FROM u ORDER BY 1 DESC",
        &[6, 5, 4, 3, 2, 1],
    );
}

/// The order of a UNION: an explicit NULLS FIRST / LAST was not honored, a
/// key that named no output column was dropped, and `ORDER BY a, id` sorted
/// by one key alone.
#[test]
fn the_order_of_a_union() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    assert_eq!(
        rows(
            &db,
            "SELECT a FROM t UNION SELECT v FROM u ORDER BY 1 NULLS LAST"
        ),
        texts(&[
            &["-1"],
            &["0"],
            &["5"],
            &["10"],
            &["20"],
            &["30"],
            &["40"],
            &["50"],
            &["NULL"]
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a FROM t UNION SELECT v FROM u ORDER BY 1 DESC NULLS LAST"
        ),
        texts(&[
            &["50"],
            &["40"],
            &["30"],
            &["20"],
            &["10"],
            &["5"],
            &["0"],
            &["-1"],
            &["NULL"]
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a FROM t UNION SELECT v FROM u ORDER BY a DESC NULLS FIRST"
        ),
        texts(&[
            &["NULL"],
            &["50"],
            &["40"],
            &["30"],
            &["20"],
            &["10"],
            &["5"],
            &["0"],
            &["-1"]
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a FROM t UNION ALL SELECT v FROM u ORDER BY 1 DESC NULLS FIRST LIMIT 4 OFFSET 2"
        ),
        // Three NULLs come first; OFFSET 2 leaves one of them in.
        texts(&[&["NULL"], &["50"], &["40"], &["30"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, a FROM t UNION SELECT id, v FROM u ORDER BY a NULLS LAST, id DESC"
        ),
        texts(&[
            &["3", "-1"],
            &["6", "0"],
            &["4", "5"],
            &["1", "5"],
            &["2", "10"],
            &["3", "20"],
            &["1", "30"],
            &["6", "40"],
            &["5", "50"],
            &["5", "NULL"],
            &["4", "NULL"],
            &["2", "NULL"]
        ])
    );
}

/// MIN and MAX over values of two types follow the order ORDER BY sorts by:
/// numbers first, then text. The first value seen used to stay for both.
#[test]
fn min_and_max_over_values_of_two_types() {
    let dir = TempDir::new().unwrap();
    let db = database(dir.path());
    assert_eq!(
        rows(
            &db,
            "SELECT MIN(COALESCE(a, 'x')) AS m, MAX(COALESCE(a, 'x')) AS x FROM t"
        ),
        texts(&[&["-1", "x"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT MIN(v) AS m, MAX(v) AS x FROM (SELECT CASE WHEN e = 1 THEN a ELSE 'k' END AS v FROM t) s"
        ),
        texts(&[&["0", "k"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT MIN(v) AS m, MAX(v) AS x FROM (SELECT CASE WHEN e = 2 THEN 'b' ELSE 'a' END AS v FROM t) s"
        ),
        texts(&[&["a", "b"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT e, MIN(COALESCE(a, 'x')) AS m, MAX(COALESCE(a, 'x')) AS x FROM t GROUP BY e ORDER BY e"
        ),
        texts(&[&["1", "0", "x"], &["2", "-1", "x"]])
    );
    // What a sort by the same key puts first and last.
    assert_eq!(
        rows(
            &db,
            "SELECT COALESCE(a, 'x') AS v FROM t ORDER BY v LIMIT 1"
        ),
        texts(&[&["-1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COALESCE(a, 'x') AS v FROM t ORDER BY v DESC LIMIT 1"
        ),
        texts(&[&["x"]])
    );
    // One type: as before.
    assert_eq!(
        rows(&db, "SELECT MIN(a) AS m, MAX(a) AS x FROM t"),
        texts(&[&["-1", "5"]])
    );
    assert_eq!(
        rows(&db, "SELECT MIN(id + e) AS m, MAX(id + e) AS x FROM t"),
        texts(&[&["3", "7"]])
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(a) AS c, SUM(a) AS s, AVG(a) AS v FROM t"),
        texts(&[&["4", "9", "2.25"]])
    );
}
