//! JOIN 之后不带限定的列名在两侧都有时的行为。
//!
//! 0.18.6 上投影取行里"第一个以 `.列名` 结尾的键"，取哪一侧取决于 HashMap 的迭代
//! 顺序: `SELECT name FROM emp JOIN dept ON emp.id = dept.id` 每行可能各取一侧;
//! `GROUP BY name` 的分组键和 SELECT 里的值可以不是同一侧。同一个列名写进表达式
//! （`COUNT(name)`）则早就报 "Ambiguous column"。SQLite / PostgreSQL / MySQL 在这里
//! 都报错，现在 SELECT 列表和 GROUP BY 也一样。带限定的名字（`dept.name`）、只在一侧
//! 出现的列名、`SELECT *` 不受影响。

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    for s in [
        "CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, dept_id INT)",
        "CREATE TABLE dept (id INT PRIMARY KEY, name TEXT, loc TEXT)",
        "CREATE TABLE dep2 (id INT PRIMARY KEY, dname TEXT)",
        "INSERT INTO emp VALUES (1, 'Alice', 1), (2, 'Bob', 2), (3, 'Cara', 9)",
        "INSERT INTO dept VALUES (1, 'Sales', 'NY'), (2, 'Eng', 'SF')",
        "INSERT INTO dep2 VALUES (1, 'Sales2'), (2, 'Eng2')",
    ] {
        db.execute(s).unwrap();
    }
    (db, dir)
}

/// 执行到结果; 错误原样返回
fn run(db: &Database, sql: &str) -> Result<(Vec<String>, Vec<Vec<String>>), String> {
    let r = db
        .execute(sql)
        .map_err(|e| format!("{e}"))?
        .materialize()
        .map_err(|e| format!("{e:?}"))?;
    let (cols, rows) = match r {
        QueryResult::Select { columns, rows } => (columns, rows),
        other => return Err(format!("not a select: {other:?}")),
    };
    Ok((
        cols.iter().map(|s| s.as_str().to_string()).collect(),
        rows.iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Text(t) => t.as_str().to_string(),
                        Value::Integer(i) => i.to_string(),
                        Value::Null => "NULL".to_string(),
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect(),
    ))
}

fn ids(db: &Database, sql: &str) -> Vec<String> {
    run(db, sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .1
        .iter()
        .map(|r| r.join(","))
        .collect()
}

macro_rules! eq {
    ($got:expr, $want:expr, $what:expr) => {
        assert_eq!($got, $want, "{}", $what)
    };
}

/// 两侧都有的裸列名出现在 SELECT 列表 / GROUP BY 里: 报错，不是 NULL、不是随机取一侧
#[test]
fn ambiguous_bare_column_in_select_list_or_group_by_is_an_error() {
    let (db, _dir) = setup();
    // (FROM, 报错的列, 期望的报错信息)
    let joins = [
        (
            "emp JOIN dept ON emp.id = dept.id",
            "name",
            "Ambiguous column 'name' matches: dept.name, emp.name",
        ),
        (
            "emp INNER JOIN dept ON emp.id = dept.id",
            "name",
            "Ambiguous column 'name' matches: dept.name, emp.name",
        ),
        (
            "emp LEFT JOIN dept ON emp.id = dept.id",
            "name",
            "Ambiguous column 'name' matches: dept.name, emp.name",
        ),
        (
            "emp, dept",
            "name",
            "Ambiguous column 'name' matches: dept.name, emp.name",
        ),
        (
            "emp e JOIN dept d ON e.id = d.id",
            "name",
            "Ambiguous column 'name' matches: d.name, e.name",
        ),
        (
            "emp e JOIN dept d ON e.id = d.id",
            "id",
            "Ambiguous column 'id' matches: d.id, e.id",
        ),
        (
            "emp JOIN dep2 ON emp.id = dep2.id",
            "id",
            "Ambiguous column 'id' matches: dep2.id, emp.id",
        ),
        (
            "emp JOIN dept ON emp.id = dept.id",
            "id",
            "Ambiguous column 'id' matches: dept.id, emp.id",
        ),
    ];
    for (j, column, message) in joins {
        let shapes = [
            format!("SELECT {column} FROM {j}"),
            format!("SELECT emp.{column}, {column} FROM {j}"),
            format!("SELECT {column} AS x FROM {j}"),
            format!("SELECT DISTINCT {column} FROM {j}"),
            format!("SELECT {column} FROM {j} ORDER BY {column}"),
            format!("SELECT {column} FROM {j} ORDER BY 1"),
            format!("SELECT {column} FROM {j} LIMIT 1"),
            format!("SELECT {column} FROM {j} WHERE emp.id <= 2"),
            format!("SELECT dept.loc FROM {j} WHERE {column} = {column}"),
            format!("SELECT dept.loc FROM {j} ORDER BY {column}"),
            format!("SELECT {column}, COUNT(*) FROM {j} GROUP BY {column}"),
            format!("SELECT COUNT(*) FROM {j} GROUP BY {column}"),
            format!("SELECT UPPER({column}) FROM {j}"),
            format!("SELECT {column} || '' FROM {j}"),
            format!("SELECT x.{column} FROM (SELECT {column} FROM {j}) x"),
            format!("SELECT {column} FROM {j} UNION ALL SELECT {column} FROM {j}"),
        ];
        // `ON` 里两侧都有的裸列名。`dept.loc` 只在 dept 里，其余子句没有裸列名
        let on = format!(
            "SELECT dept.loc FROM emp JOIN dept ON {column} = dept.{column} WHERE emp.id <= 2"
        );
        let err = run(&db, &on)
            .err()
            .unwrap_or_else(|| panic!("{on}: returned a result, want an error"));
        assert!(
            err.contains("Ambiguous column '")
                && err.contains(&format!("' matches: dept.{column}, emp.{column}")),
            "{on}: unexpected error {err:?}"
        );
        for sql in shapes {
            let got = run(&db, &sql);
            let err = got
                .err()
                .unwrap_or_else(|| panic!("{sql}: returned a result, want an error"));
            assert!(
                err.contains(message),
                "{sql}: unexpected error {err:?} (want {message:?})"
            );
        }
    }
}

/// 带限定的名字、只在一侧出现的列名、`SELECT *` 照常
#[test]
fn qualified_and_unambiguous_columns_still_resolve() {
    let (db, _dir) = setup();
    let j = "emp JOIN dept ON emp.id = dept.id";
    for (sql, cols_want, want) in [
        (
            format!("SELECT emp.name FROM {j}"),
            vec!["name"],
            vec!["Alice", "Bob"],
        ),
        (
            format!("SELECT dept.name FROM {j}"),
            vec!["name"],
            vec!["Sales", "Eng"],
        ),
        (
            format!("SELECT * FROM {j} ORDER BY emp.id"),
            vec!["id", "name", "dept_id", "id", "name", "loc"],
            vec!["1,Alice,1,1,Sales,NY", "2,Bob,2,2,Eng,SF"],
        ),
        (
            format!("SELECT emp.name AS name FROM {j}"),
            vec!["name"],
            vec!["Alice", "Bob"],
        ),
        (
            format!("SELECT emp.id, dept.id FROM {j}"),
            vec!["id", "id"],
            vec!["1,1", "2,2"],
        ),
        (
            format!("SELECT loc FROM {j}"),
            vec!["loc"],
            vec!["NY", "SF"],
        ),
    ] {
        let (cols, rows) = run(&db, &sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        eq!(cols, cols_want, "{sql}: 列名");
        eq!(
            rows.iter().map(|r| r.join(",")).collect::<Vec<_>>(),
            want,
            "{sql}"
        );
    }
    let (cols, rows) = run(
        &db,
        "SELECT emp.id, emp.name FROM emp e JOIN dept d ON e.id = d.id ORDER BY e.id",
    )
    .unwrap();
    eq!(cols, vec!["id", "name"], "列名");
    eq!(
        rows.iter().map(|r| r.join(",")).collect::<Vec<_>>(),
        vec!["1,Alice", "2,Bob"],
        "别名限定的名字"
    );
    // 只在一侧出现的裸列名
    for (sql, want) in [
        (
            "SELECT name FROM emp JOIN dep2 ON emp.id = dep2.id",
            vec!["Alice", "Bob"],
        ),
        (
            "SELECT dname FROM emp JOIN dep2 ON emp.id = dep2.id",
            vec!["Sales2", "Eng2"],
        ),
        (
            "SELECT loc, COUNT(*) FROM emp JOIN dept ON emp.id = dept.id GROUP BY loc ORDER BY loc",
            vec!["NY,1", "SF,1"],
        ),
        (
            "SELECT emp.name, COUNT(*) FROM emp JOIN dept ON emp.id = dept.id GROUP BY emp.name ORDER BY emp.name",
            vec!["Alice,1", "Bob,1"],
        ),
        (
            "SELECT dept.name, COUNT(*) FROM emp JOIN dept ON emp.id = dept.id GROUP BY dept.name ORDER BY dept.name",
            vec!["Eng,1", "Sales,1"],
        ),
        (
            "SELECT dept_id, COUNT(*) FROM emp JOIN dept ON emp.id = dept.id GROUP BY dept_id ORDER BY dept_id",
            vec!["1,1", "2,1"],
        ),
    ] {
        eq!(ids(&db, sql), want, "{sql}");
    }
    // 表起别名后用别名限定
    eq!(
        ids(
            &db,
            "SELECT e.name FROM emp e JOIN dept d ON e.id = d.id ORDER BY e.id"
        ),
        vec!["Alice", "Bob"],
        "别名限定"
    );
    // GROUP BY 里的名字先按输入列解析（与 PostgreSQL 相同）: `GROUP BY name` 两侧都有
    // 就是歧义，哪怕它同时是输出列的名字
    for sql in [
        "SELECT emp.id, dept.name FROM emp JOIN dept ON emp.id = dept.id GROUP BY name",
        "SELECT emp.id, dept.name FROM emp JOIN dept ON emp.id = dept.id GROUP BY name ORDER BY name",
        "SELECT COUNT(*) FROM emp JOIN dept ON emp.id = dept.id GROUP BY name",
    ] {
        let err = run(&db, sql).expect_err(format!("{sql} should be an error").as_str());
        assert!(err.contains("Ambiguous column 'name'"), "{sql}: {err:?}");
    }
    // ORDER BY 里与输出列同名的不带限定的名字指的是输出列
    for (sql, want) in [
        (
            "SELECT dept.name FROM emp JOIN dept ON emp.id = dept.id GROUP BY dept.name ORDER BY name",
            vec!["Eng", "Sales"],
        ),
        (
            "SELECT emp.id, dept.name FROM emp JOIN dept ON emp.id = dept.id ORDER BY name",
            vec!["2,Eng", "1,Sales"],
        ),
        (
            "SELECT emp.name AS n FROM emp JOIN dept ON emp.id = dept.id GROUP BY n ORDER BY n",
            vec!["Alice", "Bob"],
        ),
        (
            "SELECT emp.id, dept.name AS n FROM emp JOIN dept ON emp.id = dept.id ORDER BY n",
            vec!["2,Eng", "1,Sales"],
        ),
        (
            "SELECT dept.name FROM emp JOIN dept ON emp.id = dept.id ORDER BY dept.loc",
            vec!["Sales", "Eng"],
        ),
    ] {
        eq!(ids(&db, sql), want, "{sql}");
    }
    // FROM 里有子查询 / CTE: 不做两侧判定，列照常解析
    for (sql, want) in [
        (
            "SELECT x.name FROM (SELECT emp.id, emp.name FROM emp JOIN dept ON emp.id = dept.id) x ORDER BY x.id",
            vec!["Alice", "Bob"],
        ),
        (
            "WITH c AS (SELECT emp.id, emp.name FROM emp JOIN dept ON emp.id = dept.id) \
             SELECT name, dname FROM c JOIN dep2 ON c.id = dep2.id ORDER BY c.id",
            vec!["Alice,Sales2", "Bob,Eng2"],
        ),
        // 子查询里自己的不带限定的列名（dep2.id）与外层两侧的列同名，不是外层的列
        (
            "SELECT emp.name FROM emp JOIN dept ON emp.id = dept.id \
             WHERE EXISTS (SELECT 1 FROM dep2 WHERE id = emp.dept_id) ORDER BY emp.id",
            vec!["Alice", "Bob"],
        ),
    ] {
        eq!(ids(&db, sql), want, "{sql}");
    }
    eq!(
        ids(
            &db,
            "SELECT d.name FROM emp e JOIN dept d ON e.id = d.id ORDER BY d.id"
        ),
        vec!["Sales", "Eng"],
        "别名限定（右表）"
    );
}
