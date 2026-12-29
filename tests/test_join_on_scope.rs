//! 🔴 0.18.9 regression — an ON clause that names a table joined LATER.
//!
//! Fault of 0.18.8: `FROM a JOIN b ON b.k = c.k JOIN c ON a.g = c.k` — the
//! ON of `a JOIN b` reads `c`, which is not joined at that point. The
//! statement was accepted and the predicate silently dropped: the first join
//! degenerated into a cross product (6 rows where the valid nesting gives
//! 2, `COUNT(*)` 6 against 2). SQLite refuses the LEFT JOIN form ("ON clause
//! references tables to its right"), PostgreSQL and MySQL refuse both.
//!
//! MoteDB now refuses the statement: "ON clause references table 'c' before
//! it is joined". Every ON may name the tables joined so far only — the left
//! side of its own join and everything to the left of it.

use motedb::{Database, QueryResult};
use tempfile::TempDir;

const SETUP: [&str; 6] = [
    "CREATE TABLE a (id INTEGER PRIMARY KEY, g INT)",
    "CREATE TABLE b (id INTEGER PRIMARY KEY, k INT)",
    "CREATE TABLE c (id INTEGER PRIMARY KEY, k INT)",
    "INSERT INTO a (id, g) VALUES (1, 1), (2, 2), (3, 3)",
    "INSERT INTO b (id, k) VALUES (1, 1), (2, 1), (3, 2)",
    "INSERT INTO c (id, k) VALUES (1, 2), (2, 2)",
];

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    for sql in SETUP {
        db.execute(sql).unwrap();
    }
    (dir, db)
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
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    motedb::types::Value::Integer(i) => i.to_string(),
                    motedb::types::Value::Null => "NULL".to_string(),
                    other => panic!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

fn error_of(db: &Database, sql: &str) -> String {
    match db.execute(sql) {
        Ok(_) => panic!("{sql}: accepted"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn on_naming_a_later_table_is_refused() {
    let (_dir, db) = setup();
    for sql in [
        // the later table on the right of the first ON
        "SELECT a.id, b.id, c.id FROM a JOIN b ON b.k = c.k JOIN c ON a.g = c.k",
        // on the left, inside a larger predicate
        "SELECT a.id, b.id, c.id FROM a JOIN b ON b.k = c.k JOIN c ON a.g = b.k",
        "SELECT a.id, b.id FROM a JOIN b ON a.g = b.k AND c.k > 0 JOIN c ON a.g = c.k",
        // an aggregate over the misnested join
        "SELECT COUNT(*) FROM a JOIN b ON b.k = c.k JOIN c ON a.g = c.k",
        // the second join naming the third table, the first naming the second
        "SELECT a.id, b.id, c.id FROM a JOIN b ON b.k = c.k JOIN c ON a.g = c.k \
         JOIN a AS a2 ON a2.g = b.k",
        // LEFT JOIN form — the one SQLite refuses too
        "SELECT a.id, b.id FROM a LEFT JOIN b ON b.k = c.k JOIN c ON a.g = c.k",
        // the later table under an alias
        "SELECT a.id, b.id, c.id FROM a JOIN b ON b.k = cy.k JOIN c AS cy ON a.g = cy.k",
    ] {
        let err = error_of(&db, sql);
        assert!(
            err.contains("ON clause references table 'c' before it is joined")
                || err.contains("ON clause references table 'cy' before it is joined"),
            "{sql}: {err}"
        );
    }
}

#[test]
fn on_naming_the_tables_joined_so_far_still_runs() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.g = b.k JOIN c ON b.k = c.k"
        ),
        vec![vec!["2", "3", "1"], vec!["2", "3", "2"]]
    );
    // the second ON reads the first table (both rows of c have k = 2)
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.g = b.k JOIN c ON c.k = a.g"
        ),
        vec![vec!["2", "3", "1"], vec!["2", "3", "2"]]
    );
    // both earlier tables in one predicate, plus a WHERE on the last one
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.g = b.k JOIN c ON b.k = c.k \
             WHERE c.id > 1 ORDER BY a.id"
        ),
        vec![vec!["2", "3", "2"]]
    );
    // the ON of the first join may not read the second — and doesn't
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.g = b.k JOIN c ON a.g = b.k AND b.id = c.id"
        ),
        vec![vec!["1", "1", "1"], vec!["1", "2", "2"]]
    );
    // LEFT / RIGHT joins with a well-scoped ON
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.g = b.k LEFT JOIN c ON b.k = c.k \
             ORDER BY a.id, b.id, c.id"
        ),
        vec![
            vec!["1", "1", "NULL"],
            vec!["1", "2", "NULL"],
            vec!["2", "3", "1"],
            vec!["2", "3", "2"],
            vec!["3", "NULL", "NULL"],
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.g = b.k RIGHT JOIN c ON b.k = c.k \
             ORDER BY a.id"
        ),
        vec![vec!["2", "3", "1"], vec!["2", "3", "2"]]
    );
    // aggregates and GROUP BY over the valid nesting
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*), SUM(a.g) FROM a JOIN b ON a.g = b.k JOIN c ON b.k = c.k"
        ),
        vec![vec!["2", "4"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, COUNT(*) FROM a JOIN b ON a.g = b.k JOIN c ON b.k = c.k GROUP BY a.id"
        ),
        vec![vec!["2", "2"]]
    );
}

#[test]
fn aliases_and_derived_tables_scope_their_on() {
    let (_dir, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT x.id, y.id FROM a AS x JOIN b AS y ON x.g = y.k JOIN c AS z ON y.k = z.k"
        ),
        vec![vec!["2", "3"], vec!["2", "3"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT x.id, y.id FROM (SELECT * FROM a) x JOIN (SELECT * FROM b) y ON x.g = y.k \
             WHERE y.k > 1"
        ),
        vec![vec!["2", "3"]]
    );
    // a derived table's ON may not read the table to its right
    let err = error_of(
        &db,
        "SELECT x.id, y.id FROM (SELECT * FROM a) x JOIN (SELECT * FROM b) y ON y.k = z.k \
         JOIN c z ON x.g = z.k",
    );
    assert!(
        err.contains("ON clause references table 'z' before it is joined"),
        "{err}"
    );
}

#[test]
fn an_unknown_column_of_the_on_is_still_refused() {
    let (_dir, db) = setup();
    let err = error_of(&db, "SELECT a.id, b.id FROM a JOIN b ON a.g = nosuch");
    assert!(err.contains("nosuch"), "{err}");
}
