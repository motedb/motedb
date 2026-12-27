//! 🔴 0.18.9 regression — a window function whose source is a JOIN, and two
//! name rules of a window query.
//!
//! * `SELECT …, ROW_NUMBER() OVER (…) FROM a JOIN b ON …` was refused as a
//!   whole ("Window query needs FROM table"); the window path took a table, a
//!   CTE or a derived table only. The rows come from the general join path now
//!   — every join type, its `WHERE`, its fast paths — and the names follow the
//!   rule of every join: a qualified name is exact, a bare name that exists on
//!   one side only needs no qualifier, a bare name that exists on both sides is
//!   an error.
//! * The alias of a column is its output name, on the window path too (on a
//!   single table as well): `SELECT id AS a, ROW_NUMBER() OVER (…) …` named
//!   the column `id`, and `ORDER BY a` matched nothing — the key was dropped.
//! * A qualified `ORDER BY` key is a column of the source, never an output
//!   column that happens to carry its bare name (`ORDER BY d.name` next to
//!   `e.name`).
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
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

fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { columns, rows } = result else {
        panic!("{sql}: no rows");
    };
    (
        columns,
        rows.iter().map(|r| r.iter().map(fmt).collect()).collect(),
    )
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    run(db, sql).1
}

fn rows_lit(db: &Database, sql: &str, expected: &[&[&str]]) {
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
    assert_eq!(rows(db, sql), expected, "{sql}");
}

#[test]
fn qualified_names_in_partition_and_order() {
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT emp.name, ROW_NUMBER() OVER (PARTITION BY emp.dept_id ORDER BY emp.sal DESC, emp.id) AS rn \
         FROM emp JOIN dept ON emp.dept_id = dept.id ORDER BY emp.id",
        &[
            &["ann", "1"],
            &["bob", "2"],
            &["cid", "1"],
            &["dee", "2"],
            &["fax", "3"],
        ],
    );
    // aliases on both sides; a rank per department name
    rows_lit(
        &db,
        "SELECT e.name, RANK() OVER (PARTITION BY d.name ORDER BY e.sal DESC) AS r \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["ann", "1"],
            &["bob", "2"],
            &["cid", "1"],
            &["dee", "1"],
            &["fax", "2"],
        ],
    );
    // the alias of the SELECT list is not a column of the source: the key is
    // written with its table
    rows_lit(
        &db,
        "SELECT e.id, dept.name AS dn, RANK() OVER (PARTITION BY dept.name ORDER BY e.sal) \
         FROM emp e JOIN dept ON dept_id = dept.id ORDER BY e.id",
        &[
            &["1", "eng", "3"],
            &["2", "eng", "1"],
            &["3", "ops", "1"],
            &["4", "ops", "1"],
            &["6", "eng", "1"],
        ],
    );
    // the WHERE of the statement belongs to the source
    rows_lit(
        &db,
        "SELECT e.name, ROW_NUMBER() OVER (ORDER BY e.sal DESC) AS rn \
         FROM emp e JOIN dept d ON e.dept_id = d.id WHERE d.name <> 'ops' ORDER BY e.id",
        &[&["ann", "1"], &["bob", "2"], &["fax", "3"]],
    );
    // a three-way join, keys of the outer tables
    rows_lit(
        &db,
        "SELECT x.name, ROW_NUMBER() OVER (PARTITION BY d.name ORDER BY x.sal, x.id) AS rn \
         FROM dept d JOIN emp x ON x.dept_id = d.id JOIN emp e ON e.id = x.id \
         ORDER BY x.id",
        &[
            &["ann", "3"],
            &["bob", "1"],
            &["cid", "1"],
            &["dee", "2"],
            &["fax", "2"],
        ],
    );
}

#[test]
fn bare_names_on_a_join_source() {
    let (_d, db) = setup();
    // a column that exists on one side only needs no qualifier
    rows_lit(
        &db,
        "SELECT e.id, SUM(sal) OVER (PARTITION BY dept_id ORDER BY sal) AS s \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["1", "230"],
            &["2", "140"],
            &["3", "160"],
            &["4", "160"],
            &["6", "140"],
        ],
    );
    // a column that exists on both sides is an error without its table —
    // in the SELECT list, in a partition key, in an order key, in the WHERE
    for sql in [
        "SELECT id, ROW_NUMBER() OVER (ORDER BY e.sal) FROM emp e JOIN dept d ON e.dept_id = d.id",
        "SELECT e.name, ROW_NUMBER() OVER (PARTITION BY id ORDER BY e.sal) FROM emp e JOIN dept d ON e.dept_id = d.id",
        "SELECT e.name, ROW_NUMBER() OVER (ORDER BY name) FROM emp e JOIN dept d ON e.dept_id = d.id",
        "SELECT e.name, SUM(e.sal + id) OVER () FROM emp e JOIN dept d ON e.dept_id = d.id",
        "SELECT e.name FROM emp e JOIN dept d ON e.dept_id = d.id \
         WHERE name = 'eng' ORDER BY ROW_NUMBER() OVER (ORDER BY e.sal)",
    ] {
        let err = db
            .execute(sql)
            .and_then(|r| r.materialize())
            .expect_err(sql);
        assert!(
            err.to_string().contains("Ambiguous column"),
            "{sql}: {err}"
        );
    }
    // with the table it is not ambiguous
    rows_lit(
        &db,
        "SELECT e.id, ROW_NUMBER() OVER (ORDER BY d.id, e.sal, e.id) AS rn \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["1", "3"],
            &["2", "1"],
            &["3", "4"],
            &["4", "5"],
            &["6", "2"],
        ],
    );
    // a column that exists nowhere is an error, as on a single table
    for sql in [
        "SELECT e.name, ROW_NUMBER() OVER (PARTITION BY d.nosuch) FROM emp e JOIN dept d ON e.dept_id = d.id",
        "SELECT e.name, ROW_NUMBER() OVER (ORDER BY nosuch) FROM emp e JOIN dept d ON e.dept_id = d.id",
    ] {
        let err = db
            .execute(sql)
            .and_then(|r| r.materialize())
            .expect_err(sql);
        assert!(err.to_string().contains("not found"), "{sql}: {err}");
    }
}

#[test]
fn outer_joins_derived_tables_and_ctes() {
    let (_d, db) = setup();
    // LEFT JOIN: the unmatched row is a partition of its own (the NULL name)
    rows_lit(
        &db,
        "SELECT e.name, d.name AS dname, ROW_NUMBER() OVER (PARTITION BY d.name ORDER BY e.sal, e.id) AS rn \
         FROM emp e LEFT JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["ann", "eng", "3"],
            &["bob", "eng", "1"],
            &["cid", "ops", "1"],
            &["dee", "ops", "2"],
            &["eve", "NULL", "1"],
            &["fax", "eng", "2"],
        ],
    );
    // RIGHT JOIN: the department without employees
    rows_lit(
        &db,
        "SELECT e.name, COUNT(*) OVER (PARTITION BY d.name) AS c \
         FROM emp e RIGHT JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["NULL", "1"],
            &["ann", "3"],
            &["bob", "3"],
            &["cid", "2"],
            &["dee", "2"],
            &["fax", "3"],
        ],
    );
    // a derived table on one side
    rows_lit(
        &db,
        "SELECT p.name, s.total, RANK() OVER (ORDER BY s.total DESC) AS r \
         FROM dept p JOIN (SELECT dept_id, SUM(sal) AS total FROM emp GROUP BY dept_id) s \
         ON s.dept_id = p.id ORDER BY p.id",
        &[&["eng", "230", "1"], &["ops", "160", "2"]],
    );
    // a CTE on one side
    rows_lit(
        &db,
        "WITH d AS (SELECT id, name FROM dept WHERE id < 3) \
         SELECT e.name, ROW_NUMBER() OVER (PARTITION BY d.name ORDER BY e.sal) AS rn \
         FROM emp e JOIN d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["ann", "3"],
            &["bob", "1"],
            &["cid", "1"],
            &["dee", "2"],
            &["fax", "2"],
        ],
    );
}

#[test]
fn star_group_by_distinct_and_a_derived_table() {
    let (_d, db) = setup();
    rows_lit(
        &db,
        "SELECT e.*, ROW_NUMBER() OVER (ORDER BY e.sal, e.id) AS rn \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["1", "1", "ann", "90", "5"],
            &["2", "1", "bob", "70", "1"],
            &["3", "2", "cid", "80", "3"],
            &["4", "2", "dee", "80", "4"],
            &["6", "1", "fax", "70", "2"],
        ],
    );
    rows_lit(
        &db,
        "SELECT *, 1 AS one FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["1", "1", "ann", "90", "1", "eng", "1"],
            &["2", "1", "bob", "70", "1", "eng", "1"],
            &["3", "2", "cid", "80", "2", "ops", "1"],
            &["4", "2", "dee", "80", "2", "ops", "1"],
            &["6", "1", "fax", "70", "1", "eng", "1"],
        ],
    );
    // over GROUP BY: the window sees the groups of the join (worked before)
    rows_lit(
        &db,
        "SELECT d.name, RANK() OVER (ORDER BY SUM(e.sal) DESC) AS r \
         FROM emp e JOIN dept d ON e.dept_id = d.id GROUP BY d.name ORDER BY r",
        &[&["eng", "1"], &["ops", "2"]],
    );
    // DISTINCT after the window
    rows_lit(
        &db,
        "SELECT DISTINCT e.dept_id, RANK() OVER (PARTITION BY e.dept_id ORDER BY e.sal) AS r \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.dept_id, r",
        &[&["1", "1"], &["1", "3"], &["2", "1"]],
    );
    // the usual shape: the best paid employee of every department
    rows_lit(
        &db,
        "SELECT q.name FROM \
         (SELECT e.name, ROW_NUMBER() OVER (PARTITION BY e.dept_id ORDER BY e.sal DESC) AS rn \
          FROM emp e JOIN dept d ON e.dept_id = d.id) q \
         WHERE q.rn = 1 ORDER BY q.name",
        &[&["ann"], &["cid"]],
    );
    // in INSERT … SELECT
    db.execute("CREATE TABLE top (name TEXT)").unwrap();
    db.execute(
        "INSERT INTO top SELECT q.name FROM \
         (SELECT e.name, ROW_NUMBER() OVER (PARTITION BY e.dept_id ORDER BY e.sal DESC) AS rn \
          FROM emp e JOIN dept d ON e.dept_id = d.id) q WHERE q.rn = 1",
    )
    .unwrap();
    rows_lit(
        &db,
        "SELECT name FROM top ORDER BY name",
        &[&["ann"], &["cid"]],
    );
}

#[test]
fn order_by_limit_and_every_window_function() {
    let (_d, db) = setup();
    // an expression key on the columns of both sides
    rows_lit(
        &db,
        "SELECT e.id, NTILE(2) OVER (ORDER BY e.sal + e.id) AS b \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["1", "2"],
            &["2", "1"],
            &["3", "1"],
            &["4", "2"],
            &["6", "1"],
        ],
    );
    // ORDER BY an alias: the exact output name before the bare name of
    // another output column (`a` and `b` are both `id`)
    rows_lit(
        &db,
        "SELECT e.id AS a, d.id AS b, ROW_NUMBER() OVER () AS rn \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY b DESC, a LIMIT 3",
        &[&["3", "2", "3"], &["4", "2", "4"], &["1", "1", "1"]],
    );
    // ORDER BY the qualified column itself
    rows_lit(
        &db,
        "SELECT e.id AS a, d.id AS b, ROW_NUMBER() OVER () AS rn \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY d.id DESC, e.id LIMIT 3",
        &[&["3", "2", "3"], &["4", "2", "4"], &["1", "1", "1"]],
    );
    rows_lit(
        &db,
        "SELECT e.name, LAG(e.sal) OVER (PARTITION BY d.id ORDER BY e.id) AS prev \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id",
        &[
            &["ann", "NULL"],
            &["bob", "90"],
            &["cid", "NULL"],
            &["dee", "80"],
            &["fax", "70"],
        ],
    );
    rows_lit(
        &db,
        "SELECT d.name, e.name FROM emp e JOIN dept d ON e.dept_id = d.id \
         ORDER BY ROW_NUMBER() OVER (ORDER BY e.sal DESC) LIMIT 2",
        &[&["eng", "ann"], &["ops", "cid"]],
    );
    // a window in an expression, next to NULLS LAST
    rows_lit(
        &db,
        "SELECT e.name, CASE WHEN RANK() OVER (PARTITION BY d.id ORDER BY e.sal DESC) = 1 \
         THEN 'top' ELSE d.name END AS k \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY d.name NULLS LAST, e.sal DESC, e.id LIMIT 3",
        &[&["ann", "top"], &["bob", "eng"], &["fax", "eng"]],
    );
    // the default order: NULLs first
    rows_lit(
        &db,
        "SELECT e.id FROM emp e LEFT JOIN dept d ON e.dept_id = d.id \
         ORDER BY ROW_NUMBER() OVER (ORDER BY d.name, e.id) LIMIT 2",
        &[&["5"], &["1"]],
    );
    let (cols, _) = run(
        &db,
        "SELECT ROW_NUMBER() OVER (PARTITION BY d.name ORDER BY e.sal) FROM emp e JOIN dept d ON e.dept_id = d.id",
    );
    assert_eq!(
        cols,
        vec!["ROW_NUMBER() OVER (PARTITION BY d.name ORDER BY e.sal)"]
    );
}

#[test]
fn the_alias_of_a_column_is_its_output_name() {
    let (_d, db) = setup();
    let (cols, _) = run(&db, "SELECT id AS a FROM emp ORDER BY a LIMIT 1");
    assert_eq!(cols, vec!["a"]);
    let (cols, _) = run(&db, "SELECT id AS a, ROW_NUMBER() OVER () FROM emp");
    assert_eq!(cols, vec!["a", "ROW_NUMBER() OVER ()"]);
    let (cols, _) = run(
        &db,
        "SELECT emp.id AS a, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM emp",
    );
    assert_eq!(cols, vec!["a", "rn"]);
    rows_lit(
        &db,
        "SELECT id AS a, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM emp ORDER BY a DESC LIMIT 1",
        &[&["6", "6"]],
    );
    // a qualified ORDER BY key is a column of the source, never an output
    // column that happens to carry its bare name: `ORDER BY emp.name` next
    // to `sal AS name` sorted by sal
    rows_lit(
        &db,
        "SELECT sal AS name, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM emp ORDER BY emp.name, id",
        &[
            &["90", "1"],
            &["70", "2"],
            &["80", "3"],
            &["80", "4"],
            &["60", "5"],
            &["70", "6"],
        ],
    );
    // on a JOIN source: `a` and `b` are both `id`, the aliases tell them
    // apart in ORDER BY
    rows_lit(
        &db,
        "SELECT e.id AS a, d.id AS b, ROW_NUMBER() OVER () AS rn \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY b DESC, a LIMIT 3",
        &[&["3", "2", "3"], &["4", "2", "4"], &["1", "1", "1"]],
    );
    // a bare key that is the name of an output column names that output
    rows_lit(
        &db,
        "SELECT e.id AS id, d.id AS b, ROW_NUMBER() OVER () AS rn \
         FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY id DESC LIMIT 2",
        &[&["6", "1", "5"], &["4", "2", "4"]],
    );
    let (cols, _) = run(
        &db,
        "SELECT e.id AS a, d.id AS b, ROW_NUMBER() OVER () AS rn \
         FROM emp e JOIN dept d ON e.dept_id = d.id LIMIT 1",
    );
    assert_eq!(cols, vec!["a", "b", "rn"]);
}
