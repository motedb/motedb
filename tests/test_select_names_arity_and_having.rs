//! 🔴 0.18.8 regression — names a SELECT statement gets wrong, the arguments
//! an aggregate function is given, and `HAVING` where it does not belong.
//!
//! All of these were accepted without a word and answered with a wrong result:
//!
//! * a column that does not exist, inside an aggregate (`COUNT(nosuch)` = the
//!   row count, `SUM(nosuch)` = 0), in `HAVING` (`… GROUP BY g HAVING nosuch >
//!   1` → no rows), in the SELECT list of a window query (`…, nosuch` → NULL);
//! * an aggregate with the wrong number of arguments, evaluated on its first
//!   argument only (`SUM(x, y)` summed `x`, `MIN(a, b)` returned the minimum of
//!   `a`);
//! * an aggregate in `WHERE`, evaluated per row — `WHERE SUM(x) > 0` gave no
//!   row at all;
//! * `HAVING` on a query without `GROUP BY` and without an aggregate in the
//!   SELECT list, ignored (`SELECT g FROM t HAVING 1 = 0` → every row; `SELECT
//!   DISTINCT x FROM t HAVING COUNT(*) > 100` → the integers came back as
//!   denormal floats).
//!
//! SQLite refuses each of them; so does MoteDB now.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g TEXT, x INT, y INT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1,'a',10,1), (2,'b',20,2), (3,'c',30,3)")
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
                    Value::Text(t) => t.as_str().to_string(),
                    Value::Bool(b) => b.to_string(),
                    Value::Float(f) => format!("{f}"),
                    other => panic!("{sql}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

fn is_error(db: &Database, sql: &str, needle: &str) {
    match db.execute(sql) {
        Err(e) => assert!(
            e.to_string().contains(needle),
            "`{sql}`: expected an error mentioning {needle:?}, got {e}"
        ),
        Ok(r) => {
            let shown = format!("{:?}", r.materialize());
            panic!("`{sql}`: expected an error mentioning {needle:?}, got {shown}")
        }
    }
}

#[test]
fn an_unknown_column_inside_an_aggregate_or_in_having_is_an_error() {
    let (_d, db) = setup();
    for sql in [
        "SELECT COUNT(nosuch) FROM t",
        "SELECT SUM(nosuch) FROM t",
        "SELECT AVG(nosuch) FROM t",
        "SELECT MIN(nosuch) FROM t",
        "SELECT GROUP_CONCAT(nosuch) FROM t",
        "SELECT STDDEV(nosuch) FROM t",
        "SELECT COUNT(DISTINCT nosuch) FROM t",
        "SELECT g, SUM(nosuch) FROM t GROUP BY g",
        "SELECT g, COUNT(*) FROM t GROUP BY g HAVING COUNT(nosuch) > 0",
        "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY SUM(nosuch)",
        "SELECT g FROM t GROUP BY g HAVING nosuch > 1",
        "SELECT COUNT(*) FROM t HAVING nosuch > 1",
        "SELECT MAX(x) FROM t HAVING nosuch > 1",
        // the SELECT list of a window query
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn, nosuch FROM t",
        "SELECT id FROM t ORDER BY nosuch",
        "SELECT COUNT(*) FROM t ORDER BY nosuch",
    ] {
        is_error(&db, sql, "nosuch");
    }
    // an output alias that does not exist
    is_error(&db, "SELECT g FROM t GROUP BY g HAVING c > 1", "c");
    // an alias that does exist is fine
    assert_eq!(
        rows(
            &db,
            "SELECT g, COUNT(*) AS c FROM t GROUP BY g HAVING c > 0 ORDER BY g"
        ),
        vec![["a", "1"], ["b", "1"], ["c", "1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT g FROM t GROUP BY g HAVING SUM(x) > 15 ORDER BY g"
        ),
        vec![["b"], ["c"]]
    );
}

#[test]
fn an_aggregate_function_takes_its_own_number_of_arguments() {
    let (_d, db) = setup();
    for (sql, func) in [
        ("SELECT SUM(x, y) FROM t", "SUM"),
        ("SELECT SUM() FROM t", "SUM"),
        ("SELECT COUNT(1, 2) FROM t", "COUNT"),
        ("SELECT AVG(1, 2) FROM t", "AVG"),
        ("SELECT MIN(3, 1, 2) FROM t", "MIN"),
        ("SELECT MAX(1, 2) FROM t", "MAX"),
        ("SELECT MIN(x, y) FROM t", "MIN"),
        ("SELECT g, MAX(x, y) FROM t GROUP BY g", "MAX"),
        (
            "SELECT g, SUM(x) FROM t GROUP BY g HAVING SUM(x, y) > 0",
            "SUM",
        ),
        (
            "SELECT g, SUM(x) FROM t GROUP BY g ORDER BY SUM(x, y)",
            "SUM",
        ),
        ("SELECT g FROM t WHERE MIN(x, y) > 0", "MIN"),
        ("SELECT g FROM t ORDER BY MIN(x, y)", "MIN"),
        ("SELECT SUM(DISTINCT x, y) FROM t", "SUM"),
        ("SELECT FIRST(x) FROM t", "FIRST"),
    ] {
        is_error(&db, sql, func);
    }
    // the right number: one, none for COUNT, two for the time-series pair
    assert_eq!(
        rows(
            &db,
            "SELECT SUM(x), COUNT(*), COUNT(), AVG(y), MIN(x), MAX(y), \
             GROUP_CONCAT(g), GROUP_CONCAT(g, '-'), FIRST(x, id), LAST(x, id) FROM t"
        ),
        vec![["60", "3", "3", "2", "10", "3", "a,b,c", "a-b-c", "10", "30"]]
    );
}

#[test]
fn an_aggregate_in_where_or_in_a_join_condition_is_an_error() {
    let (_d, db) = setup();
    is_error(
        &db,
        "SELECT * FROM t WHERE SUM(x) > 0",
        "misuse of aggregate",
    );
    is_error(
        &db,
        "SELECT g FROM t WHERE COUNT(*) > 1",
        "misuse of aggregate",
    );
    is_error(
        &db,
        "SELECT g FROM t WHERE x < AVG(x) ORDER BY g",
        "misuse of aggregate",
    );
    is_error(
        &db,
        "SELECT a.id FROM t a JOIN t b ON SUM(a.x) > 0",
        "misuse of aggregate",
    );
    // in HAVING it is where it belongs
    assert_eq!(
        rows(
            &db,
            "SELECT g FROM t GROUP BY g HAVING SUM(x) > 15 ORDER BY g"
        ),
        vec![["b"], ["c"]]
    );
}

#[test]
fn having_on_a_non_aggregate_query_is_an_error() {
    let (_d, db) = setup();
    // An aggregate over this table used to leave its rows in the legacy
    // columnar cache — the DISTINCT paths read that cache.
    db.execute("SELECT COUNT(*), g FROM t HAVING COUNT(*) > 0")
        .unwrap();
    for sql in [
        "SELECT g FROM t HAVING 1 = 0",
        "SELECT g FROM t HAVING 1 = 1",
        "SELECT g FROM t HAVING MAX(x) > 0",
        "SELECT * FROM t HAVING COUNT(*) > 0",
        "SELECT g, x FROM t WHERE x > 10 HAVING SUM(x) > 0",
        "SELECT DISTINCT g FROM t HAVING COUNT(*) > 100",
        "SELECT DISTINCT x FROM t HAVING COUNT(*) > 100",
        "SELECT DISTINCT x FROM t HAVING MAX(x) = 1",
        "SELECT DISTINCT g FROM t WHERE x > 10 HAVING COUNT(*) > 100",
    ] {
        is_error(&db, sql, "HAVING clause on a non-aggregate query");
    }
    // an aggregate in the SELECT list: one implicit group
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t HAVING COUNT(*) > 100"),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(&db, "SELECT MAX(x) FROM t HAVING MAX(x) > 5"),
        vec![["30"]]
    );
    assert_eq!(
        rows(&db, "SELECT MAX(x) FROM t HAVING MAX(x) > 50"),
        Vec::<Vec<String>>::new()
    );
    // HAVING on GROUP BY as before
    assert_eq!(
        rows(&db, "SELECT g FROM t GROUP BY g HAVING 1 = 0"),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(&db, "SELECT x, COUNT(*) FROM t GROUP BY x ORDER BY x"),
        vec![["10", "1"], ["20", "1"], ["30", "1"]]
    );
    assert_eq!(
        rows(&db, "SELECT DISTINCT x FROM t ORDER BY x DESC LIMIT 2"),
        vec![["30"], ["20"]]
    );
}

#[test]
fn a_negative_ordinal_in_order_by_is_an_error() {
    let (_d, db) = setup();
    is_error(&db, "SELECT id FROM t ORDER BY -1", "ORDER BY -1");
    is_error(&db, "SELECT id FROM t ORDER BY 0", "ORDER BY 0");
    is_error(&db, "SELECT id, x FROM t ORDER BY x, -1", "ORDER BY -1");
    is_error(
        &db,
        "SELECT g FROM t UNION SELECT g FROM t ORDER BY -1",
        "ORDER BY -1",
    );
    assert_eq!(
        rows(&db, "SELECT id, x FROM t ORDER BY 2 DESC, 1"),
        vec![["3", "30"], ["2", "20"], ["1", "10"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT g FROM t WHERE id = 1 UNION SELECT g FROM t WHERE id = 3 ORDER BY 1 DESC"
        ),
        vec![["c"], ["a"]]
    );
}
