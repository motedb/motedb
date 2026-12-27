//! 🔴 0.18.9 regression — a column dropped with `ALTER TABLE … DROP COLUMN`
//! is not a column of the table any more, on every path.
//!
//! 0.18.8: a single-table `SELECT f FROM a` failed as it should — but `WHERE
//! f > 1`, `COUNT(f)` and `ORDER BY f` read the values the column held before
//! the drop, and `DELETE FROM a WHERE f > 1` deleted rows by them. Every JOIN
//! path listed the column in `SELECT *` with those values, and `SELECT a.f`,
//! `WHERE a.f > 1`, `ORDER BY a.f` and `GROUP BY a.f` over a join read them.
//!
//! A dropped column is handled as a column that does not exist: naming it is
//! `Column not found`, `SELECT *` leaves it out.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, g INT, s TEXT, f FLOAT, b BLOB)")
        .unwrap();
    db.execute(
        "INSERT INTO a VALUES (1,1,'aa',0.5,x'0102'),(2,1,'bb',1.5,x'0304'),\
         (3,2,'dd',2.5,x'0506'),(4,NULL,NULL,NULL,NULL)",
    )
    .unwrap();
    db.execute("CREATE TABLE d (aid INT, k INT, t TEXT)")
        .unwrap();
    db.execute("INSERT INTO d VALUES (1,1,'p'),(2,2,'q'),(2,3,'r'),(5,4,'s')")
        .unwrap();
    db.execute("CREATE TABLE e (eid INT, k INT, w INT)")
        .unwrap();
    db.execute("INSERT INTO e VALUES (1,1,7),(2,2,8)").unwrap();
    db.execute("ALTER TABLE a DROP COLUMN f").unwrap();
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        Value::Float(f) => format!("{f:?}"),
        Value::Blob(b) => format!("blob[{}]", b.len()),
        other => panic!("{other:?}"),
    }
}

/// The rows of a statement, each cell as text.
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

fn cols(db: &Database, sql: &str) -> Vec<String> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { columns, .. } = result else {
        panic!("{sql}: no rows");
    };
    columns
}

fn rows_lit(db: &Database, sql: &str, expected: &[&[&str]]) {
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
    assert_eq!(rows(db, sql), expected, "{sql}");
}

/// Naming the dropped column is an error — whatever reads it.
fn names_a_dropped_column(db: &Database, sql: &str) {
    let err = db
        .execute(sql)
        .err()
        .unwrap_or_else(|| panic!("{sql}: read the dropped column"));
    assert!(err.to_string().contains("Column not found"), "{sql}: {err}");
}

#[test]
fn a_single_table_does_not_read_it() {
    let (_d, db) = setup();
    for sql in [
        "SELECT f FROM a",
        "SELECT a.f, g FROM a",
        "SELECT * FROM a WHERE f > 1",
        "SELECT id FROM a WHERE a.f > 1",
        "SELECT * FROM a WHERE g = 1 AND f > 0",
        "SELECT * FROM a WHERE g = 1 AND NOT (f > 2)",
        "SELECT * FROM a WHERE f + 1 > 2",
        "SELECT * FROM a WHERE COALESCE(f, 0) > 0",
        "SELECT * FROM a WHERE f IS NOT NULL",
        "SELECT * FROM a WHERE f IN (1.5, 2.5)",
        "SELECT MAX(f) FROM a",
        "SELECT COUNT(f), MIN(a.f) FROM a",
        "SELECT SUM(f) FROM a WHERE g = 1",
        "SELECT id FROM a GROUP BY id HAVING MAX(f) > 1",
        "SELECT f, COUNT(*) FROM a GROUP BY f",
        "SELECT id FROM a ORDER BY f DESC",
        "SELECT id FROM a ORDER BY a.f DESC",
        "SELECT * FROM a WHERE a.id = 1 OR a.f > 0",
    ] {
        names_a_dropped_column(&db, sql);
    }
    // the other columns are as they were
    rows_lit(
        &db,
        "SELECT * FROM a ORDER BY id",
        &[
            &["1", "1", "aa", "blob[2]"],
            &["2", "1", "bb", "blob[2]"],
            &["3", "2", "dd", "blob[2]"],
            &["4", "NULL", "NULL", "NULL"],
        ],
    );
}

#[test]
fn delete_and_update_do_not_act_on_it() {
    let (_d, db) = setup();
    for sql in [
        "DELETE FROM a WHERE f > 1",
        "DELETE FROM a WHERE f IS NOT NULL",
        "DELETE FROM a WHERE g = 1 AND f > 0",
        "UPDATE a SET g = 9 WHERE f > 1",
        "UPDATE a SET f = 9 WHERE id = 1",
    ] {
        names_a_dropped_column(&db, sql);
    }
    // 0.18.8: the first of these deleted the two rows whose `f` was above 1
    rows_lit(
        &db,
        "SELECT id FROM a ORDER BY id",
        &[&["1"], &["2"], &["3"], &["4"]],
    );
    // the columns that remain are written as before; a row written after the
    // drop has what it gives
    db.execute("UPDATE a SET g = 9 WHERE id = 1").unwrap();
    db.execute("INSERT INTO a VALUES (7, 1, 'gg', x'0708')")
        .unwrap();
    rows_lit(
        &db,
        "SELECT * FROM a ORDER BY id",
        &[
            &["1", "9", "aa", "blob[2]"],
            &["2", "1", "bb", "blob[2]"],
            &["3", "2", "dd", "blob[2]"],
            &["4", "NULL", "NULL", "NULL"],
            &["7", "1", "gg", "blob[2]"],
        ],
    );
}

#[test]
fn select_star_over_a_join_leaves_it_out() {
    let (_d, db) = setup();
    // every join path: the two-table fast path, the multi-way one, the
    // general one
    for sql in [
        "SELECT * FROM a JOIN d ON a.id = d.aid",
        "SELECT * FROM a, d WHERE a.id = d.aid",
        "SELECT * FROM a LEFT JOIN d ON a.id = d.aid",
        "SELECT * FROM a RIGHT JOIN d ON a.id = d.aid",
        "SELECT * FROM a INNER JOIN d ON a.id = d.aid AND d.k > 1",
        "SELECT * FROM a JOIN d ON a.id = 1",
        "SELECT * FROM a CROSS JOIN d",
        "SELECT * FROM a JOIN d ON a.id = d.aid OR a.g = d.k",
        "SELECT * FROM a JOIN d ON a.id = d.aid JOIN e ON d.k = e.k",
        "SELECT * FROM a JOIN d ON a.id = d.aid, e WHERE e.k = d.k",
        "SELECT * FROM a LEFT JOIN d ON a.id = d.aid JOIN e ON d.k = e.k",
        "SELECT * FROM a AS x JOIN a AS y ON x.id = y.id",
        "SELECT * FROM a JOIN d ON a.id = d.aid WHERE a.id IN (SELECT aid FROM d)",
        "SELECT * FROM a JOIN d ON a.id = d.aid WHERE EXISTS (SELECT 1 FROM e WHERE e.k = d.k)",
        "SELECT * FROM a JOIN d ON a.id = d.aid LIMIT 1 OFFSET 1",
        "SELECT * FROM a JOIN d ON a.id = d.aid UNION ALL SELECT * FROM a JOIN d ON a.id = d.aid",
        "SELECT DISTINCT * FROM a JOIN d ON a.id = d.aid",
        "SELECT *, d.k FROM a JOIN d ON a.id = d.aid",
        "SELECT d.*, a.id FROM a JOIN d ON a.id = d.aid",
        "SELECT a.*, e.w FROM a JOIN d ON a.id = d.aid JOIN e ON d.k = e.k",
    ] {
        let columns = cols(&db, sql);
        let dropped = columns
            .iter()
            .filter(|c| c.rsplit('.').next() == Some("f"))
            .count();
        assert_eq!(dropped, 0, "{sql}: {columns:?}");
    }
    // 0.18.8 named them `id, g, s, f, b, aid, k, t` — and read `f`
    assert_eq!(
        cols(&db, "SELECT * FROM a JOIN d ON a.id = d.aid"),
        vec!["id", "g", "s", "b", "aid", "k", "t"]
    );
    assert_eq!(
        cols(&db, "SELECT * FROM a AS x JOIN a AS y ON x.id = y.id"),
        vec!["id", "g", "s", "b", "id", "g", "s", "b"]
    );
    assert_eq!(
        cols(
            &db,
            "SELECT * FROM a JOIN d ON a.id = d.aid JOIN e ON d.k = e.k"
        ),
        vec!["id", "g", "s", "b", "aid", "k", "t", "eid", "k", "w"]
    );
    assert_eq!(
        cols(&db, "SELECT *, d.k FROM a JOIN d ON a.id = d.aid"),
        vec!["id", "g", "s", "b", "aid", "k", "t", "k"]
    );
    rows_lit(
        &db,
        "SELECT * FROM a JOIN d ON a.id = d.aid",
        &[
            &["1", "1", "aa", "blob[2]", "1", "1", "p"],
            &["2", "1", "bb", "blob[2]", "2", "2", "q"],
            &["2", "1", "bb", "blob[2]", "2", "3", "r"],
        ],
    );
    rows_lit(
        &db,
        "SELECT * FROM a LEFT JOIN d ON a.id = d.aid ORDER BY a.id, d.k",
        &[
            &["1", "1", "aa", "blob[2]", "1", "1", "p"],
            &["2", "1", "bb", "blob[2]", "2", "2", "q"],
            &["2", "1", "bb", "blob[2]", "2", "3", "r"],
            &["3", "2", "dd", "blob[2]", "NULL", "NULL", "NULL"],
            &["4", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"],
        ],
    );
}

#[test]
fn a_join_does_not_name_it() {
    let (_d, db) = setup();
    for sql in [
        "SELECT a.f FROM a JOIN d ON a.id = d.aid",
        "SELECT f FROM a JOIN d ON a.id = d.aid",
        "SELECT a.id, d.k FROM a JOIN d ON a.id = d.aid WHERE a.f > 1",
        "SELECT a.id FROM a JOIN d ON a.id = d.aid WHERE f > 1",
        "SELECT * FROM a JOIN d ON a.id = d.aid ORDER BY a.f",
        "SELECT * FROM a JOIN d ON a.id = d.aid ORDER BY f",
        "SELECT * FROM a JOIN d ON a.id = d.aid AND a.f > 1",
        "SELECT a.f, COUNT(*) AS n FROM a JOIN d ON a.id = d.aid GROUP BY a.f",
        "SELECT a.id FROM a JOIN d ON a.id = d.aid GROUP BY a.id HAVING MAX(a.f) > 1",
        "SELECT a.f FROM a LEFT JOIN d ON a.id = d.aid WHERE d.aid IS NULL",
        "SELECT a.f FROM a RIGHT JOIN d ON a.id = d.aid",
        // the general path
        "SELECT a.f FROM a JOIN d ON a.id = 1",
        "SELECT * FROM a JOIN d ON a.id = d.aid OR a.g = d.k WHERE a.f > 1",
        // three tables
        "SELECT a.f FROM a JOIN d ON a.id = d.aid JOIN e ON d.k = e.k",
        "SELECT * FROM a JOIN d ON a.id = d.aid, e WHERE e.k = d.k ORDER BY a.f",
        "SELECT x.f FROM a AS x JOIN a AS y ON x.id = y.id",
    ] {
        names_a_dropped_column(&db, sql);
    }
}

#[test]
fn a_column_of_that_name_on_another_table_is_its_own() {
    let (_d, db) = setup();
    db.execute("CREATE TABLE d2 (aid INT, f INT)").unwrap();
    db.execute("INSERT INTO d2 VALUES (1, 11), (3, 33)")
        .unwrap();
    // qualified: the other table's
    rows_lit(
        &db,
        "SELECT d2.f FROM a JOIN d2 ON a.id = d2.aid ORDER BY d2.f",
        &[&["11"], &["33"]],
    );
    // bare: one table has the column now, so it is that one's — 0.18.8 took
    // the dropped one for a second column of that name
    rows_lit(
        &db,
        "SELECT f FROM a JOIN d2 ON a.id = d2.aid ORDER BY f",
        &[&["11"], &["33"]],
    );
    rows_lit(
        &db,
        "SELECT a.id, f FROM a JOIN d2 ON a.id = d2.aid ORDER BY a.id",
        &[&["1", "11"], &["3", "33"]],
    );
    assert_eq!(
        cols(&db, "SELECT * FROM a JOIN d2 ON a.id = d2.aid"),
        vec!["id", "g", "s", "b", "aid", "f"]
    );
    // a predicate on it is that table's
    rows_lit(
        &db,
        "SELECT a.id FROM a JOIN d2 ON a.id = d2.aid WHERE d2.f > 20",
        &[&["3"]],
    );
}

#[test]
fn after_a_reopen() {
    let (dir, db) = setup();
    db.execute("INSERT INTO a VALUES (7, 1, 'gg', x'0708')")
        .unwrap();
    db.checkpoint().unwrap();
    let path = dir.path().to_path_buf();
    drop(db);
    let db = Database::open(&path).unwrap();
    assert_eq!(
        cols(&db, "SELECT * FROM a JOIN d ON a.id = d.aid"),
        vec!["id", "g", "s", "b", "aid", "k", "t"]
    );
    assert_eq!(
        cols(
            &db,
            "SELECT * FROM a JOIN d ON a.id = d.aid JOIN e ON d.k = e.k"
        ),
        vec!["id", "g", "s", "b", "aid", "k", "t", "eid", "k", "w"]
    );
    for sql in [
        "SELECT a.f FROM a JOIN d ON a.id = d.aid",
        "SELECT * FROM a WHERE f > 1",
        "DELETE FROM a WHERE f > 1",
    ] {
        names_a_dropped_column(&db, sql);
    }
    rows_lit(
        &db,
        "SELECT id FROM a ORDER BY id",
        &[&["1"], &["2"], &["3"], &["4"], &["7"]],
    );
    db.close().unwrap();
}
