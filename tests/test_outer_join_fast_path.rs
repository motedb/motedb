//! 🚀 0.18.9 — LEFT / RIGHT JOIN on the positional two-table path.
//!
//! An equi-join of two tables with a simple projection (`FROM a LEFT JOIN b ON
//! a.k = b.k`, a `WHERE`, `ORDER BY`, `LIMIT`, expressions) used to take the
//! general path only: a `SqlRow` per row of both tables and one per joined
//! row — 90–100 ms for 32768 × 32768 rows where INNER JOIN takes 10 ms on
//! the positional path. The outer joins take that path now (10–15 ms). This
//! suite pins the results of the shapes it covers — the rows kept without a
//! other conjuncts of `ON` (a condition of the join, not of the kept row),
//! a `WHERE` on either side, aliases, either order in `ON`, `*`, paging, the
//! lookup by primary key, a missing column.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, k INT, v INT, s TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO a VALUES (1,1,10,'x'),(2,2,20,'y'),(3,3,30,'z'),(4,NULL,40,'n'),(5,1,50,'w')",
    )
    .unwrap();
    db.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, k INT, w INT)")
        .unwrap();
    db.execute("INSERT INTO b VALUES (1,1,100),(2,2,200),(3,9,900),(4,NULL,400)")
        .unwrap();
    db.execute("CREATE TABLE p (id INTEGER PRIMARY KEY, v INT)")
        .unwrap();
    db.execute("INSERT INTO p VALUES (1,10),(2,20),(3,30),(7,70)")
        .unwrap();
    db.execute("CREATE TABLE c (id INTEGER PRIMARY KEY, pid INT, x INT)")
        .unwrap();
    db.execute(
        "INSERT INTO c VALUES (1,1,100),(2,5,500),(3,3,300),(4,NULL,400),(5,2,200),(6,7,700)",
    )
    .unwrap();
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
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

fn rows_lit(db: &Database, sql: &str, expected: &[&[&str]]) {
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
    assert_eq!(rows(db, sql), expected, "{sql}");
}

#[test]
fn left_join_keeps_the_rows_without_a_match() {
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k ORDER BY a.id, b.id",
        &[
            &["1", "100"],
            &["2", "200"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "100"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE b.w > 150 ORDER BY a.id",
        &[&["2", "200"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.v > 15 ORDER BY a.id, b.id",
        &[&["2", "200"], &["3", "NULL"], &["4", "NULL"], &["5", "100"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k AND b.w > 150 ORDER BY a.id, b.id",
        &[
            &["1", "NULL"],
            &["2", "200"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "NULL"],
        ],
    );
    rows_lit(
        &db,
        "SELECT * FROM a LEFT JOIN b ON a.k = b.k ORDER BY a.id, b.id",
        &[
            &["1", "1", "10", "x", "1", "1", "100"],
            &["2", "2", "20", "y", "2", "2", "200"],
            &["3", "3", "30", "z", "NULL", "NULL", "NULL"],
            &["4", "NULL", "40", "n", "NULL", "NULL", "NULL"],
            &["5", "1", "50", "w", "1", "1", "100"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE b.w IS NULL ORDER BY a.id",
        &[&["3", "NULL"], &["4", "NULL"]],
    );
    rows_lit(&db, "SELECT q.id FROM (SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k) q WHERE q.w IS NULL ORDER BY q.id", &[&["3"], &["4"]]);
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k LIMIT 3",
        &[&["1", "100"], &["2", "200"], &["3", "NULL"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k LIMIT 2 OFFSET 3",
        &[&["4", "NULL"], &["5", "100"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.id, a.v, b.w FROM a LEFT JOIN b ON a.id = b.id ORDER BY a.id",
        &[
            &["1", "1", "10", "100"],
            &["2", "2", "20", "200"],
            &["3", "3", "30", "900"],
            &["4", "4", "40", "400"],
            &["5", "NULL", "50", "NULL"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.id, a.v, b.w FROM a LEFT JOIN b ON a.id = b.id AND b.w > 150 ORDER BY a.id",
        &[
            &["1", "NULL", "10", "NULL"],
            &["2", "2", "20", "200"],
            &["3", "3", "30", "900"],
            &["4", "4", "40", "400"],
            &["5", "NULL", "50", "NULL"],
        ],
    );
    rows_lit(&db, "SELECT a.id, b.id, a.v, b.w FROM a LEFT JOIN b ON a.id = b.id AND b.w > 150 ORDER BY a.id DESC LIMIT 2", &[&["5", "NULL", "50", "NULL"], &["4", "4", "40", "400"]]);
    rows_lit(&db, "SELECT a.id, b.id, a.v, b.w FROM a LEFT JOIN b ON a.id = b.id WHERE b.w > 150 ORDER BY a.id", &[&["2", "2", "20", "200"], &["3", "3", "30", "900"], &["4", "4", "40", "400"]]);
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.s = b.k ORDER BY a.id, b.id",
        &[
            &["1", "NULL"],
            &["2", "NULL"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "NULL"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.w ORDER BY a.id, b.id",
        &[
            &["1", "NULL"],
            &["2", "NULL"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "NULL"],
        ],
    );
    rows_lit(&db, "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE NOT (b.w > 150) ORDER BY a.id, b.id", &[&["1", "100"], &["5", "100"]]);
    rows_lit(&db, "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE b.w IS NOT NULL ORDER BY a.id, b.id", &[&["1", "100"], &["2", "200"], &["5", "100"]]);
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.k IN (1, 3) ORDER BY a.id, b.id",
        &[&["1", "100"], &["3", "NULL"], &["5", "100"]],
    );
    rows_lit(&db, "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.k BETWEEN 1 AND 2 ORDER BY a.id, b.id", &[&["1", "100"], &["2", "200"], &["5", "100"]]);
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.k <> 1 ORDER BY a.id, b.id",
        &[&["2", "200"], &["3", "NULL"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.id = 5 AND b.id = 1",
        &[&["5", "100"]],
    );
    assert!(
        rows(
            &db,
            "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.id = 5 AND b.id = 2"
        )
        .is_empty(),
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.id = 5 AND b.id = 2"
    );
    rows_lit(&db, "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.v >= 50 OR b.w < 150 ORDER BY a.id, b.id", &[&["1", "100"], &["5", "100"]]);
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE b.w > a.v ORDER BY a.id, b.id",
        &[&["1", "100"], &["2", "200"], &["5", "100"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.k = b.k ORDER BY a.id, b.id",
        &[&["1", "100"], &["2", "200"], &["5", "100"]],
    );
}

#[test]
fn right_join_keeps_the_rows_without_a_match() {
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a RIGHT JOIN b ON a.k = b.k ORDER BY a.id, b.id",
        &[
            &["NULL", "900"],
            &["NULL", "400"],
            &["1", "100"],
            &["2", "200"],
            &["5", "100"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a RIGHT JOIN b ON a.k = b.k AND b.w > 150 ORDER BY a.id, b.id",
        &[
            &["NULL", "100"],
            &["NULL", "900"],
            &["NULL", "400"],
            &["2", "200"],
        ],
    );
    rows_lit(
        &db,
        "SELECT x.id, y.w FROM a x RIGHT JOIN b y ON y.k = x.k ORDER BY x.id, y.id",
        &[
            &["NULL", "900"],
            &["NULL", "400"],
            &["1", "100"],
            &["2", "200"],
            &["5", "100"],
        ],
    );
    rows_lit(
        &db,
        "SELECT * FROM a RIGHT JOIN b ON a.k = b.k ORDER BY a.id, b.id",
        &[
            &["NULL", "NULL", "NULL", "NULL", "3", "9", "900"],
            &["NULL", "NULL", "NULL", "NULL", "4", "NULL", "400"],
            &["1", "1", "10", "x", "1", "1", "100"],
            &["2", "2", "20", "y", "2", "2", "200"],
            &["5", "1", "50", "w", "1", "1", "100"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a RIGHT JOIN b ON a.k = b.k WHERE b.k = 1 ORDER BY a.id",
        &[&["1", "100"], &["5", "100"]],
    );
    rows_lit(
        &db,
        "SELECT b.id, a.v FROM b RIGHT JOIN a ON a.k = b.k ORDER BY a.id, b.id",
        &[
            &["1", "10"],
            &["2", "20"],
            &["NULL", "30"],
            &["NULL", "40"],
            &["1", "50"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a RIGHT JOIN b ON b.k = a.k ORDER BY a.id, b.id",
        &[
            &["NULL", "900"],
            &["NULL", "400"],
            &["1", "100"],
            &["2", "200"],
            &["5", "100"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.id, a.v, b.w FROM a RIGHT JOIN b ON a.id = b.id ORDER BY a.id",
        &[
            &["1", "1", "10", "100"],
            &["2", "2", "20", "200"],
            &["3", "3", "30", "900"],
            &["4", "4", "40", "400"],
        ],
    );
    rows_lit(&db, "SELECT a.id, b.id, a.v, b.w FROM a RIGHT JOIN b ON a.id = b.id AND b.w > 150 ORDER BY a.id", &[&["NULL", "1", "NULL", "100"], &["2", "2", "20", "200"], &["3", "3", "30", "900"], &["4", "4", "40", "400"]]);
    assert!(
        rows(
            &db,
            "SELECT a.id, b.w FROM a RIGHT JOIN b ON a.k = b.k WHERE a.id = 5 AND b.id = 2"
        )
        .is_empty(),
        "SELECT a.id, b.w FROM a RIGHT JOIN b ON a.k = b.k WHERE a.id = 5 AND b.id = 2"
    );
}

#[test]
fn aliases_the_other_order_expressions_and_paging() {
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT x.id, y.w FROM a x LEFT JOIN b y ON y.k = x.k ORDER BY x.id, y.id",
        &[
            &["1", "100"],
            &["2", "200"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "100"],
        ],
    );
    rows_lit(&db, "SELECT a.id, a.v + b.w AS s, COALESCE(b.w, -1) AS c FROM a LEFT JOIN b ON a.k = b.k ORDER BY a.id, b.id", &[&["1", "110", "100"], &["2", "220", "200"], &["3", "NULL", "-1"], &["4", "NULL", "-1"], &["5", "150", "100"]]);
    rows_lit(
        &db,
        "SELECT DISTINCT a.k FROM a LEFT JOIN b ON a.k = b.k ORDER BY a.k",
        &[&["NULL"], &["1"], &["2"], &["3"]],
    );
    rows_lit(&db, "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k ORDER BY b.w DESC NULLS LAST, a.id LIMIT 3 OFFSET 1", &[&["1", "100"], &["5", "100"], &["3", "NULL"]]);
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k ORDER BY a.id DESC LIMIT 2",
        &[&["5", "100"], &["4", "NULL"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.k = 1 ORDER BY a.id, b.id",
        &[&["1", "100"], &["5", "100"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k ORDER BY b.w DESC LIMIT 2",
        &[&["2", "200"], &["1", "100"]],
    );
    rows_lit(
        &db,
        "SELECT b.id, a.v FROM b LEFT JOIN a ON a.k = b.k ORDER BY b.id, a.id",
        &[
            &["1", "10"],
            &["1", "50"],
            &["2", "20"],
            &["3", "NULL"],
            &["4", "NULL"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON b.k = a.k ORDER BY a.id, b.id",
        &[
            &["1", "100"],
            &["2", "200"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "100"],
        ],
    );
    rows_lit(&db, "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k WHERE a.id < 3 OR b.id > 3 ORDER BY a.id, b.id", &[&["1", "100"], &["2", "200"]]);
}

#[test]
fn lookup_by_the_primary_key_of_the_other_side() {
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c LEFT JOIN p ON c.pid = p.id ORDER BY c.id",
        &[
            &["1", "10"],
            &["2", "NULL"],
            &["3", "30"],
            &["4", "NULL"],
            &["5", "20"],
            &["6", "70"],
        ],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c JOIN p ON c.pid = p.id ORDER BY c.id",
        &[&["1", "10"], &["3", "30"], &["5", "20"], &["6", "70"]],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM p RIGHT JOIN c ON c.pid = p.id ORDER BY c.id",
        &[
            &["1", "10"],
            &["2", "NULL"],
            &["3", "30"],
            &["4", "NULL"],
            &["5", "20"],
            &["6", "70"],
        ],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM p LEFT JOIN c ON c.pid = p.id ORDER BY c.id, p.id",
        &[&["1", "10"], &["3", "30"], &["5", "20"], &["6", "70"]],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c RIGHT JOIN p ON c.pid = p.id ORDER BY c.id, p.id",
        &[&["1", "10"], &["3", "30"], &["5", "20"], &["6", "70"]],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c LEFT JOIN p ON c.pid = p.id AND p.v > 15 ORDER BY c.id",
        &[
            &["1", "NULL"],
            &["2", "NULL"],
            &["3", "30"],
            &["4", "NULL"],
            &["5", "20"],
            &["6", "70"],
        ],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c LEFT JOIN p ON c.pid = p.id WHERE p.v > 15 ORDER BY c.id",
        &[&["3", "30"], &["5", "20"], &["6", "70"]],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c LEFT JOIN p ON c.pid = p.id WHERE c.x > 150 ORDER BY c.id",
        &[
            &["2", "NULL"],
            &["3", "30"],
            &["4", "NULL"],
            &["5", "20"],
            &["6", "70"],
        ],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c LEFT JOIN p ON c.pid = p.id ORDER BY c.id DESC LIMIT 2",
        &[&["6", "70"], &["5", "20"]],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c LEFT JOIN p ON c.pid = p.id LIMIT 2",
        &[&["1", "10"], &["2", "NULL"]],
    );
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c LEFT JOIN p ON p.id = c.pid ORDER BY c.id",
        &[
            &["1", "10"],
            &["2", "NULL"],
            &["3", "30"],
            &["4", "NULL"],
            &["5", "20"],
            &["6", "70"],
        ],
    );
    rows_lit(
        &db,
        "SELECT * FROM c LEFT JOIN p ON c.pid = p.id ORDER BY c.id",
        &[
            &["1", "1", "100", "1", "10"],
            &["2", "5", "500", "NULL", "NULL"],
            &["3", "3", "300", "3", "30"],
            &["4", "NULL", "400", "NULL", "NULL"],
            &["5", "2", "200", "2", "20"],
            &["6", "7", "700", "7", "70"],
        ],
    );
}

#[test]
fn a_column_that_does_not_exist_is_an_error() {
    let (_d, db) = setup();
    for sql in [
        "SELECT a.id FROM a LEFT JOIN b ON a.k = b.k WHERE nosuch = 1",
        "SELECT a.id FROM a LEFT JOIN b ON a.k = b.k AND a.nosuch > b.w",
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k ORDER BY nosuch",
        "SELECT a.id, nosuch FROM a LEFT JOIN b ON a.k = b.k",
        "SELECT a.id FROM a RIGHT JOIN b ON a.k = b.k WHERE nosuch = 1",
    ] {
        let err = db
            .execute(sql)
            .and_then(|r| r.materialize())
            .expect_err(sql);
        assert!(err.to_string().contains("not found"), "{sql}: {err}");
    }
}

#[test]
fn the_rows_of_the_transaction() {
    let (_d, db) = setup();
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO a VALUES (6, 9, 60, 'm')").unwrap();
    db.execute("INSERT INTO b VALUES (5, 3, 3000)").unwrap();
    db.execute("DELETE FROM b WHERE id = 1").unwrap();
    // inside: the new rows are there, the deleted one is not
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k ORDER BY a.id, b.id",
        &[
            &["1", "NULL"],
            &["2", "200"],
            &["3", "3000"],
            &["4", "NULL"],
            &["5", "NULL"],
            &["6", "900"],
        ],
    );
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a RIGHT JOIN b ON a.k = b.k ORDER BY a.id, b.id",
        &[
            &["NULL", "400"],
            &["2", "200"],
            &["3", "3000"],
            &["6", "900"],
        ],
    );
    // the lookup by primary key inside the transaction
    db.execute("INSERT INTO p VALUES (5, 50)").unwrap();
    db.execute("INSERT INTO c VALUES (7, 5, 700)").unwrap();
    db.execute("UPDATE c SET pid = 5 WHERE id = 2").unwrap();
    rows_lit(
        &db,
        "SELECT c.id, p.v FROM c LEFT JOIN p ON c.pid = p.id ORDER BY c.id",
        &[
            &["1", "10"],
            &["2", "50"],
            &["3", "30"],
            &["4", "NULL"],
            &["5", "20"],
            &["6", "70"],
            &["7", "50"],
        ],
    );
    db.execute("ROLLBACK").unwrap();
    // after the rollback: as before
    rows_lit(
        &db,
        "SELECT a.id, b.w FROM a LEFT JOIN b ON a.k = b.k ORDER BY a.id, b.id",
        &[
            &["1", "100"],
            &["2", "200"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "100"],
        ],
    );
}
