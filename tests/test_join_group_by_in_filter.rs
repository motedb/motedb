//! 🔴 0.18.9 regression — a WHERE the batch predicate compiler does not take
//! was dropped on the vectorized path of an equi-join with a GROUP BY (the
//! default executor).
//!
//! `… FROM a JOIN b ON a.k = b.k WHERE b.w IN (5, 3) GROUP BY a.h` answered
//! with every group of the join without a WHERE: the side's predicate did
//! not compile to a batch predicate (`IN`, `LIKE`, a function), and "no
//! batch predicate" was taken for "no predicate". The statement now goes to
//! the row path, which runs it.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t1 (id INTEGER PRIMARY KEY, g INT, h INT, s TEXT, f FLOAT, n INT)")
        .unwrap();
    db.execute(
        "INSERT INTO t1 VALUES (1,1,10,'apple',0.5,3),(2,1,20,'banana',1.5,NULL),\
         (3,2,NULL,NULL,2.5,4),(4,NULL,40,'apple',NULL,5),(5,2,50,'Cherry',3.5,6),\
         (6,3,60,'date',4.5,NULL),(7,NULL,NULL,NULL,5.5,7),(8,2,80,'apple',6.5,8),\
         (9,1,90,'fig',NULL,9),(10,3,100,NULL,7.5,10),(11,4,5,'kiwi',-1.5,-2),\
         (12,NULL,0,'',0.0,0)",
    )
    .unwrap();
    db.execute("CREATE TABLE t2 (k INT, g INT, v INT, w INT)")
        .unwrap();
    db.execute(
        "INSERT INTO t2 VALUES (1,1,100,1),(2,1,200,2),(3,2,300,NULL),(4,2,400,4),\
         (5,NULL,500,5),(6,3,600,6),(7,2,700,7),(8,5,800,8)",
    )
    .unwrap();
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        Value::Float(f) => format!("{f:?}"),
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

/// The rows of a statement without an `ORDER BY`, as a set.
fn rows_set(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let mut rows = rows(db, sql);
    rows.sort();
    rows
}

fn no_rows(db: &Database, sql: &str) {
    let rows = rows(db, sql);
    assert!(rows.is_empty(), "{sql}: {rows:?}");
}

const JOIN: &str = "FROM t1 JOIN t2 ON t1.g = t2.g";

#[test]
fn an_in_filter_is_applied_before_the_grouping() {
    let (_dir, db) = setup();
    // nothing matches: no group
    no_rows(
        &db,
        &format!("SELECT t1.h, COUNT(*) {JOIN} WHERE t2.w IN (5, 3) GROUP BY t1.h"),
    );
    no_rows(
        &db,
        &format!(
            "SELECT SUM(t1.f) AS c, t1.h {JOIN} WHERE t2.w IN (5, 3) GROUP BY t1.h ORDER BY c"
        ),
    );
    no_rows(
        &db,
        &format!("SELECT t1.h, COUNT(*) {JOIN} WHERE t1.h IN (2, 4) GROUP BY t1.h"),
    );
    // on the right table
    assert_eq!(
        rows(
            &db,
            &format!("SELECT t1.h, COUNT(*) {JOIN} WHERE t2.w IN (1, 4) GROUP BY t1.h ORDER BY 1")
        ),
        [
            ["NULL", "1"],
            ["10", "1"],
            ["20", "1"],
            ["50", "1"],
            ["80", "1"],
            ["90", "1"]
        ]
    );
    // on the left table
    assert_eq!(
        rows_set(
            &db,
            &format!("SELECT t1.h, SUM(t1.n) {JOIN} WHERE t1.n IN (3, 6) GROUP BY t1.h")
        ),
        [["10", "6"], ["50", "18"]]
    );
    assert_eq!(
        rows(
            &db,
            &format!(
                "SELECT SUM(t1.n), t1.h {JOIN} WHERE t1.n IN (3, 6) \
                 GROUP BY t1.g % 2, t1.h ORDER BY 2"
            )
        ),
        [["6", "10"], ["18", "50"]]
    );
}

#[test]
fn other_predicates_the_batch_compiler_does_not_take() {
    let (_dir, db) = setup();
    no_rows(
        &db,
        &format!("SELECT t1.h, COUNT(*) {JOIN} WHERE t1.s LIKE 'ki%' GROUP BY t1.h"),
    );
    assert_eq!(
        rows_set(
            &db,
            &format!("SELECT t1.g, COUNT(*) {JOIN} WHERE ABS(t2.w - 4) <= 3 GROUP BY t1.g")
        ),
        [["1", "6"], ["2", "6"], ["3", "2"]]
    );
    assert_eq!(
        rows_set(
            &db,
            &format!("SELECT t1.g, COUNT(*) {JOIN} WHERE t2.v BETWEEN 150 AND 450 GROUP BY t1.g")
        ),
        [["1", "3"], ["2", "6"]]
    );
    assert_eq!(
        rows_set(
            &db,
            &format!(
                "SELECT t1.g, COUNT(*) {JOIN} WHERE t2.w IN (1, 4) AND t1.n IS NOT NULL \
                 GROUP BY t1.g"
            )
        ),
        [["1", "2"], ["2", "3"]]
    );
}

#[test]
fn a_predicate_the_compiler_takes_is_still_applied() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            &format!("SELECT t1.h, COUNT(*) {JOIN} WHERE t2.w = 4 GROUP BY t1.h ORDER BY 1")
        ),
        [["NULL", "1"], ["50", "1"], ["80", "1"]]
    );
    assert_eq!(
        rows_set(
            &db,
            &format!("SELECT t1.h, COUNT(*) {JOIN} WHERE t2.w BETWEEN 4 AND 7 GROUP BY t1.h")
        ),
        [
            ["100", "1"],
            ["50", "2"],
            ["60", "1"],
            ["80", "2"],
            ["NULL", "2"]
        ]
    );
}
