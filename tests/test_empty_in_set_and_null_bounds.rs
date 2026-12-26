//! 🔴 0.18.8 regression — `NOT IN` an empty set, `BETWEEN` with a NULL bound,
//! and `LIMIT` / `OFFSET` in the subquery of an `IN`.
//!
//! * `x NOT IN (<empty set>)` is true for every row — NULL included, the
//!   empty set holds no NULL. It answered with no row at all (`SELECT COUNT(*)
//!   FROM t WHERE x NOT IN (SELECT … WHERE 1 = 0)` → 0), and `IN (<empty>)`
//!   matched every row.
//! * `x NOT BETWEEN 5 AND NULL` is true when `x < 5` and unknown otherwise.
//!   A NULL bound made every row unknown, so the filter kept nothing and the
//!   expression came out NULL in the SELECT list too.
//! * `x IN (SELECT … LIMIT 1 OFFSET 1)`: the `LIMIT` / `OFFSET` of the
//!   subquery were dropped — the set was the whole subquery's result.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE n (id INT PRIMARY KEY, x INT)")
        .unwrap();
    db.execute("INSERT INTO n VALUES (1,1), (2,NULL), (3,3), (4,NULL), (5,10)")
        .unwrap();
    (dir, db)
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
                    Value::Bool(b) => b.to_string(),
                    other => panic!("{sql}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

#[test]
fn not_in_an_empty_set_keeps_every_row() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT IN (SELECT x FROM n WHERE x IS NOT NULL LIMIT 0) ORDER BY id"
        ),
        vec![["1"], ["2"], ["3"], ["4"], ["5"]]
    );
    // a subquery no row satisfies
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT IN (SELECT x FROM n WHERE x > 100) ORDER BY id"
        ),
        vec![["1"], ["2"], ["3"], ["4"], ["5"]]
    );
    // the COUNT pushdown answers the same
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM n WHERE x NOT IN (SELECT x FROM n WHERE x IS NOT NULL LIMIT 0)"
        ),
        vec![["5"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT IN (SELECT x FROM n WHERE x IS NOT NULL LIMIT 0) \
             AND id > 2 ORDER BY id"
        ),
        vec![["3"], ["4"], ["5"]]
    );
    // over a derived table, with a GROUP BY
    assert_eq!(
        rows(
            &db,
            "SELECT g, COUNT(*) FROM (SELECT id, x AS g FROM n) q \
             WHERE g NOT IN (SELECT x FROM n WHERE x > 100) \
             GROUP BY g ORDER BY g NULLS LAST"
        ),
        vec![["1", "1"], ["3", "1"], ["10", "1"], ["NULL", "2"]]
    );
    // IN an empty set matches nothing
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x IN (SELECT x FROM n WHERE x IS NOT NULL LIMIT 0) ORDER BY id"
        ),
        Vec::<Vec<String>>::new()
    );
    // a set that holds a NULL: NOT IN gives no row — as before
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT IN (SELECT x FROM n) ORDER BY id"
        ),
        Vec::<Vec<String>>::new()
    );
}

#[test]
fn an_in_subquery_honours_limit_and_offset() {
    let (_d, db) = setup();
    // x = 1
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT IN (SELECT x FROM n WHERE x IS NOT NULL LIMIT 1) ORDER BY id"
        ),
        vec![["3"], ["5"]]
    );
    // x = 3 — the rows with x = 1 and x = 10 are left
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT IN \
             (SELECT x FROM n WHERE x IS NOT NULL LIMIT 1 OFFSET 1) ORDER BY id"
        ),
        vec![["1"], ["5"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x IN \
             (SELECT x FROM n WHERE x IS NOT NULL LIMIT 1 OFFSET 1) ORDER BY id"
        ),
        vec![["3"]]
    );
    // the third and fourth row: x = 3, NULL — a NULL in the set
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT IN \
             (SELECT x FROM n ORDER BY id LIMIT 2 OFFSET 2) ORDER BY id"
        ),
        Vec::<Vec<String>>::new()
    );
    // the fifth row: x = 10
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT IN \
             (SELECT x FROM n ORDER BY id LIMIT 1 OFFSET 4) ORDER BY id"
        ),
        vec![["1"], ["3"]]
    );
    // in descending order of x the first row is 10
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x IN \
             (SELECT x FROM n WHERE x IS NOT NULL ORDER BY x DESC LIMIT 1) ORDER BY id"
        ),
        vec![["5"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM n WHERE x NOT IN \
             (SELECT x FROM n WHERE x IS NOT NULL LIMIT 1)"
        ),
        vec![["2"]]
    );
}

#[test]
fn between_with_a_null_bound() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT BETWEEN 5 AND NULL ORDER BY id"
        ),
        vec![["1"], ["3"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x NOT BETWEEN NULL AND 5 ORDER BY id"
        ),
        vec![["5"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x BETWEEN 5 AND NULL ORDER BY id"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id FROM n WHERE x BETWEEN NULL AND 5 ORDER BY id"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM n WHERE x NOT BETWEEN 5 AND NULL"),
        vec![["2"]]
    );
    // in the SELECT list, on an expression, on a constant
    assert_eq!(
        rows(
            &db,
            "SELECT id, x + 0 NOT BETWEEN 5 AND NULL FROM n ORDER BY id"
        ),
        vec![
            ["1", "true"],
            ["2", "NULL"],
            ["3", "true"],
            ["4", "NULL"],
            // 10 >= 5 holds, 10 <= NULL is unknown: unknown, not false
            ["5", "NULL"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT 5 NOT BETWEEN 1 AND NULL, 5 NOT BETWEEN 6 AND NULL"
        ),
        vec![["NULL", "true"]]
    );
    // the bounds in the right order still work
    assert_eq!(
        rows(&db, "SELECT id FROM n WHERE x BETWEEN 1 AND 5 ORDER BY id"),
        vec![["1"], ["3"]]
    );
}
