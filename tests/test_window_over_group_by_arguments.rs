//! 🔴 0.18.9 regression — what a window function reads on the rows of a
//! `GROUP BY` when its argument is not a column the query outputs.
//!
//! Over a grouped source the window runs on the groups. An argument that is
//! an aggregate (`SUM(COUNT(*)) OVER ()`) or a SELECT alias was right; a
//! plain column the SELECT list does not carry — `COUNT(x) OVER (PARTITION BY
//! g)` next to `GROUP BY id, g` — was looked up on the aggregated rows, where
//! the table's column does not exist: `COUNT` gave 0 on every row, `SUM` /
//! `AVG` / `MIN` / `MAX` gave NULL, a `LAG(x)` NULL, and so did a key of the
//! window's `ORDER BY`. Such a column is an output column of the base query of
//! its own now, read like a column of the SELECT list of a grouped query.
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
    db.execute("CREATE TABLE dept (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO dept VALUES (1,'eng'),(2,'ops'),(3,'hr')")
        .unwrap();
    db.execute("CREATE TABLE emp (id INTEGER PRIMARY KEY, dept_id INT, name TEXT, sal INT)")
        .unwrap();
    db.execute(
        "INSERT INTO emp VALUES (1,1,'ann',90),(2,1,'bob',70),(3,2,'cid',80),(4,2,'dee',80),\
         (5,NULL,'eve',60),(6,1,'fax',70)",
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

fn rows_lit(db: &Database, sql: &str, expected: &[&[&str]]) {
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
    assert_eq!(rows(db, sql), expected, "{sql}");
}

#[test]
fn a_column_the_select_list_does_not_carry() {
    let (_d, db) = setup();
    // one row per group: the count of non-NULL x in the partition
    rows_lit(
        &db,
        "SELECT id, g, COUNT(x) OVER (PARTITION BY g) AS n FROM w GROUP BY id, g ORDER BY id",
        &[
            &["1", "1", "3"],
            &["2", "1", "3"],
            &["3", "2", "3"],
            &["4", "2", "3"],
            &["5", "NULL", "0"],
            &["6", "1", "3"],
            &["7", "2", "3"],
        ],
    );
    rows_lit(
        &db,
        "SELECT id, g, SUM(x) OVER (PARTITION BY g) AS s, MIN(x) OVER (PARTITION BY g) AS mn, \
         MAX(x) OVER (PARTITION BY g) AS mx FROM w GROUP BY id, g ORDER BY id",
        &[
            &["1", "1", "40", "10", "20"],
            &["2", "1", "40", "10", "20"],
            &["3", "2", "55", "5", "30"],
            &["4", "2", "55", "5", "30"],
            &["5", "NULL", "NULL", "NULL", "NULL"],
            &["6", "1", "40", "10", "20"],
            &["7", "2", "55", "5", "30"],
        ],
    );
    rows_lit(
        &db,
        "SELECT id, g, CAST(AVG(x) OVER (PARTITION BY g) AS INT) AS a FROM w GROUP BY id, g ORDER BY id",
        &[
            &["1", "1", "13"],
            &["2", "1", "13"],
            &["3", "2", "18"],
            &["4", "2", "18"],
            &["5", "NULL", "NULL"],
            &["6", "1", "13"],
            &["7", "2", "18"],
        ],
    );
    // the whole set
    rows_lit(
        &db,
        "SELECT id, COUNT(x) OVER () AS n, SUM(x) OVER () AS s FROM w GROUP BY id ORDER BY id LIMIT 2",
        &[&["1", "6", "95"], &["2", "6", "95"]],
    );
    // an expression of the column
    rows_lit(
        &db,
        "SELECT id, g, SUM(x + 1) OVER (PARTITION BY g) AS s FROM w GROUP BY id, g ORDER BY id",
        &[
            &["1", "1", "43"],
            &["2", "1", "43"],
            &["3", "2", "58"],
            &["4", "2", "58"],
            &["5", "NULL", "NULL"],
            &["6", "1", "43"],
            &["7", "2", "58"],
        ],
    );
    // a running sum, by a key the SELECT list does not carry either
    rows_lit(
        &db,
        "SELECT id, g, SUM(x) OVER (PARTITION BY g ORDER BY id) AS s FROM w GROUP BY id, g ORDER BY id",
        &[
            &["1", "1", "10"],
            &["2", "1", "30"],
            &["3", "2", "30"],
            &["4", "2", "50"],
            &["5", "NULL", "NULL"],
            &["6", "1", "40"],
            &["7", "2", "55"],
        ],
    );
    rows_lit(
        &db,
        "SELECT id, g, NTILE(2) OVER (PARTITION BY g ORDER BY x) AS b FROM w GROUP BY id, g ORDER BY id",
        &[
            &["1", "1", "1"],
            &["2", "1", "2"],
            &["3", "2", "2"],
            &["4", "2", "1"],
            &["5", "NULL", "1"],
            &["6", "1", "1"],
            &["7", "2", "1"],
        ],
    );
    rows_lit(
        &db,
        "SELECT id, g, LAG(x) OVER (PARTITION BY g ORDER BY id) AS p, FIRST_VALUE(x) OVER (PARTITION BY g ORDER BY id) AS f \
         FROM w GROUP BY id, g ORDER BY id",
        &[
            &["1", "1", "NULL", "10"],
            &["2", "1", "10", "10"],
            &["3", "2", "NULL", "30"],
            &["4", "2", "30", "30"],
            &["5", "NULL", "NULL", "NULL"],
            &["6", "1", "20", "10"],
            &["7", "2", "20", "30"],
        ],
    );
    // inside an expression, with DISTINCT
    rows_lit(
        &db,
        "SELECT DISTINCT g, SUM(x) OVER (PARTITION BY g) * 2 AS s FROM w GROUP BY id, g ORDER BY s, g",
        &[&["NULL", "NULL"], &["1", "80"], &["2", "110"]],
    );
}

#[test]
fn order_by_keys_the_select_list_does_not_carry() {
    // 🔴 0.18.9: over GROUP BY a key of the statement's ORDER BY that the
    // SELECT list does not carry — a grouping column (`ORDER BY id`), an
    // aggregate (`ORDER BY SUM(x)`), an expression of one — was looked up on
    // the grouped rows, not found, and skipped: the rows came back in the
    // order of the groups.
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT g, COUNT(x) OVER (PARTITION BY g) AS n FROM w GROUP BY id, g ORDER BY id",
        &[
            &["1", "3"],
            &["1", "3"],
            &["2", "3"],
            &["2", "3"],
            &["NULL", "0"],
            &["1", "3"],
            &["2", "3"],
        ],
    );
    rows_lit(
        &db,
        "SELECT g, COUNT(x) OVER (PARTITION BY g) AS n FROM w GROUP BY id, g ORDER BY id DESC LIMIT 2",
        &[&["2", "3"], &["1", "3"]],
    );
    rows_lit(
        &db,
        "SELECT g, RANK() OVER (ORDER BY SUM(x) DESC) AS r FROM w GROUP BY g ORDER BY SUM(x) DESC, g",
        &[&["2", "1"], &["1", "2"], &["NULL", "3"]],
    );
    rows_lit(
        &db,
        "SELECT g, RANK() OVER (ORDER BY SUM(x) DESC) AS r FROM w GROUP BY g ORDER BY SUM(x), g",
        &[&["NULL", "3"], &["1", "2"], &["2", "1"]],
    );
    // NULLs first in the ascending order of the window
    rows_lit(
        &db,
        "SELECT g, RANK() OVER (ORDER BY SUM(x)) AS r FROM w GROUP BY g ORDER BY g + 1 DESC, g",
        &[&["2", "3"], &["1", "2"], &["NULL", "1"]],
    );
    rows_lit(
        &db,
        "SELECT g, RANK() OVER (ORDER BY SUM(x)) AS r FROM w GROUP BY g ORDER BY r DESC, g",
        &[&["2", "3"], &["1", "2"], &["NULL", "1"]],
    );
    rows_lit(
        &db,
        "SELECT id, g, RANK() OVER (PARTITION BY g ORDER BY x) AS r FROM w GROUP BY id, g \
         ORDER BY g DESC, r DESC, id",
        &[
            &["3", "2", "3"],
            &["4", "2", "2"],
            &["7", "2", "1"],
            &["2", "1", "3"],
            &["1", "1", "1"],
            &["6", "1", "1"],
            &["5", "NULL", "1"],
        ],
    );
}

#[test]
fn what_was_right_before_stays() {
    let (_d, db) = setup();
    // an aggregate as the argument
    rows_lit(
        &db,
        "SELECT g, SUM(COUNT(*)) OVER () AS t FROM w GROUP BY g ORDER BY g",
        &[&["NULL", "7"], &["1", "7"], &["2", "7"]],
    );
    // a SELECT alias as the argument
    rows_lit(
        &db,
        "SELECT g, COUNT(*) AS c, SUM(c) OVER () AS t FROM w GROUP BY g ORDER BY g",
        &[&["NULL", "1", "7"], &["1", "3", "7"], &["2", "3", "7"]],
    );
    // a grouping column the SELECT list carries
    rows_lit(
        &db,
        "SELECT id, g, x, MAX(x) OVER (PARTITION BY g) AS m FROM w GROUP BY id, g, x ORDER BY id",
        &[
            &["1", "1", "10", "20"],
            &["2", "1", "20", "20"],
            &["3", "2", "30", "30"],
            &["4", "2", "20", "30"],
            &["5", "NULL", "NULL", "NULL"],
            &["6", "1", "10", "20"],
            &["7", "2", "5", "30"],
        ],
    );
    // an aggregate of the groups as the key
    rows_lit(
        &db,
        "SELECT g, RANK() OVER (ORDER BY SUM(x) DESC) AS r FROM w GROUP BY g ORDER BY r, g",
        &[&["2", "1"], &["1", "2"], &["NULL", "3"]],
    );
    // several rows per group: the column is read as a SELECT item of a
    // grouped query reads it — from one row of the group, as `x` here
    let with_x = rows(
        &db,
        "SELECT g, x, COUNT(x) OVER (PARTITION BY g) AS n FROM w GROUP BY g ORDER BY g",
    );
    assert_eq!(with_x.len(), 3);
    for r in &with_x {
        let expected = if r[1] == "NULL" { "0" } else { "1" };
        assert_eq!(r[2], expected, "{r:?}");
    }
}

#[test]
fn over_a_join_with_group_by() {
    let (_d, db) = setup();
    // one row per joined row (the grouping columns are both primary keys):
    // per department, how many of its rows have an employee
    rows_lit(
        &db,
        "SELECT d.name, e.id, COUNT(e.id) OVER (PARTITION BY d.name) AS n, COUNT(*) AS m \
         FROM dept d LEFT JOIN emp e ON e.dept_id = d.id \
         GROUP BY d.id, e.id, d.name ORDER BY d.name, e.id",
        &[
            &["eng", "1", "3", "1"],
            &["eng", "2", "3", "1"],
            &["eng", "6", "3", "1"],
            &["hr", "NULL", "0", "1"],
            &["ops", "3", "2", "1"],
            &["ops", "4", "2", "1"],
        ],
    );
    // one row per department: the column is read from one row of the group,
    // as the SELECT list of a grouped query reads it
    rows_lit(
        &db,
        "SELECT d.name, COUNT(e.id) OVER (PARTITION BY d.name) AS n, COUNT(*) AS m \
         FROM dept d LEFT JOIN emp e ON e.dept_id = d.id GROUP BY d.id, d.name ORDER BY d.name",
        &[&["eng", "1", "3"], &["hr", "0", "1"], &["ops", "1", "2"]],
    );
    // the employee's department is not a grouping column of the join
    rows_lit(
        &db,
        "SELECT e.id, e.dept_id, SUM(e.sal) OVER (PARTITION BY e.dept_id) AS s \
         FROM emp e JOIN dept d ON e.dept_id = d.id GROUP BY e.id, e.dept_id ORDER BY e.id",
        &[
            &["1", "1", "230"],
            &["2", "1", "230"],
            &["3", "2", "160"],
            &["4", "2", "160"],
            &["6", "1", "230"],
        ],
    );
    // an aggregate of the groups, over the join (was right)
    rows_lit(
        &db,
        "SELECT d.name, RANK() OVER (ORDER BY SUM(e.sal) DESC) AS r \
         FROM emp e JOIN dept d ON e.dept_id = d.id GROUP BY d.name ORDER BY r",
        &[&["eng", "1"], &["ops", "2"]],
    );
}
