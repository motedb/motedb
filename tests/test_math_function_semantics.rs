//! 🔴 数学函数在几条求值路径上规则不一致（两种执行器模式下都有，已发布的
//! 0.18.5 上同样复现）。
//!
//! * **`SQRT(负数)`、`LN(0)`、`LOG(负数)`**: 完整求值器报 InvalidArgument，
//!   投影路径把这个错误吞成 NULL（`SELECT SQRT(v) FROM t` 得到 NULL ——
//!   test_sql_functions 里的既有约定），无 FROM 的 `SELECT SQRT(-4)` 报错，
//!   WHERE 用的简单求值器给 NaN / -inf
//! * **WHERE 与 SELECT 是两种语义**（简单求值器自带一份实现）: `FLOOR(f)` /
//!   `CEIL(f)` 在 WHERE 里是浮点、在 SELECT 里是整数; `ROUND(f, 2)` 在 WHERE
//!   里第二个参数被丢掉; 文本参数在 WHERE 里是 NULL、在 SELECT 里是类型错误
//!
//! 现在: 定义域外的输入给 NULL（SQLite / MySQL 的规则）—— `WHERE SQRT(v) > 0`
//! 是过滤而不是整条查询失败; 简单求值器的数学函数交给完整求值器，
//! `WHERE FLOOR(f) = 2` 与 `SELECT FLOOR(f)` 是同一个函数; `ABS(text)` 在
//! SELECT 里与在聚合里一样是类型错误（此前 SELECT 给 NULL）。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

type Rows = Vec<Vec<Value>>;

fn i(v: i64) -> Value {
    Value::Integer(v)
}

fn fl(v: f64) -> Value {
    Value::Float(v)
}

fn query(db: &Database, sql: &str) -> Result<Rows, motedb::MoteDBError> {
    let r = db.execute(sql)?.materialize()?;
    let (_, rows) = r
        .select_rows()
        .ok_or_else(|| motedb::MoteDBError::Query("not a row result".to_string()))?;
    Ok(rows.to_vec())
}

fn ok(db: &Database, sql: &str) -> Rows {
    query(db, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn err(db: &Database, sql: &str) -> String {
    match query(db, sql) {
        Ok(rows) => panic!("{sql}: expected an error, got {rows:?}"),
        Err(e) => e.to_string(),
    }
}

fn ids(db: &Database, sql: &str) -> Vec<i64> {
    ok(db, sql)
        .into_iter()
        .map(|row| match &row[0] {
            Value::Integer(id) => *id,
            other => panic!("{sql}: id as {other:?}"),
        })
        .collect()
}

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, f REAL, s TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO t VALUES (1, -4, -1.5, 'x'), (2, 0, 0.0, 'y'), (3, 9, 4.0, 'z'), \
         (4, 16, 2.5, NULL)",
    )
    .unwrap();
    (dir, db)
}

fn near(a: &Value, want: f64, what: &str) {
    match a {
        Value::Float(got) => assert!(
            (got - want).abs() < 1e-9,
            "{what}: expected {want}, got {got}"
        ),
        other => panic!("{what}: expected Float({want}), got {other:?}"),
    }
}

/// 写缓冲里、CHECKPOINT 后、建了列索引 —— 三种布局结果相同。
fn phases(db: &Database, check: impl Fn(&Database, &str)) {
    check(db, "write buffer");
    db.execute("CHECKPOINT").unwrap();
    check(db, "after checkpoint");
    db.execute("CREATE INDEX iv ON t (v) USING COLUMN").unwrap();
    check(db, "with a column index");
}

#[test]
fn sqrt_ln_log_of_an_out_of_domain_input_are_null() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        let rows = ok(
            db,
            "SELECT id, SQRT(v), LN(v), LOG(v), LOG10(v), EXP(v) FROM t ORDER BY id",
        );
        assert_eq!(rows.len(), 4);
        // v = -4 / 0 / 9 / 16
        let sqrt = [Value::Null, fl(0.0), fl(3.0), fl(4.0)];
        for (row, want) in rows.iter().zip(sqrt) {
            let id = &row[0];
            assert_eq!(row[1].clone(), want, "[{phase}] SQRT({id:?})");
        }
        for (col, what) in [(2, "LN"), (3, "LOG"), (4, "LOG10")] {
            assert_eq!(rows[0][col], Value::Null, "[{phase}] {what}(-4)");
            assert_eq!(rows[1][col], Value::Null, "[{phase}] {what}(0)");
        }
        near(&rows[2][2], (9f64).ln(), &format!("[{phase}] LN(9)"));
        near(&rows[3][2], (16f64).ln(), &format!("[{phase}] LN(16)"));
        for (col, what) in [(3, "LOG"), (4, "LOG10")] {
            near(
                &rows[2][col],
                (9f64).log10(),
                &format!("[{phase}] {what}(9)"),
            );
            near(
                &rows[3][col],
                (16f64).log10(),
                &format!("[{phase}] {what}(16)"),
            );
        }
        near(&rows[0][5], (-4f64).exp(), &format!("[{phase}] EXP(-4)"));
        near(&rows[1][5], 1.0, &format!("[{phase}] EXP(0)"));
        near(&rows[2][5], (9f64).exp(), &format!("[{phase}] EXP(9)"));
        near(&rows[3][5], (16f64).exp(), &format!("[{phase}] EXP(16)"));
        // 无 FROM 的 SELECT 此前对同样的输入报错
        assert_eq!(
            ok(
                db,
                "SELECT SQRT(-4), SQRT(NULL), LN(0), LN(-1), LOG(0), LOG(-1), LOG10(0), SQRT(0)"
            ),
            vec![vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                fl(0.0)
            ]],
            "[{phase}]"
        );
        // 浮点列、负的浮点数
        let rows = ok(db, "SELECT id, SQRT(f), LN(f) FROM t ORDER BY id");
        assert_eq!(rows[0][1], Value::Null, "[{phase}]");
        assert_eq!(rows[0][2], Value::Null, "[{phase}]");
        assert_eq!(rows[1][1], fl(0.0), "[{phase}]");
        assert_eq!(rows[1][2], Value::Null, "[{phase}]");
        near(&rows[2][1], 2.0, &format!("[{phase}] SQRT(4.0)"));
        near(&rows[2][2], (4f64).ln(), &format!("[{phase}] LN(4.0)"));
        // 聚合里嵌套: NULL 不计入
        let rows = ok(db, "SELECT SUM(SQRT(v)), SUM(LN(v)) FROM t");
        near(&rows[0][0], 7.0, &format!("[{phase}] SUM(SQRT(v))"));
        near(
            &rows[0][1],
            (9f64).ln() + (16f64).ln(),
            &format!("[{phase}] SUM(LN(v))"),
        );
        // 定义域外的值在表达式里照常传播
        let rows = ok(
            db,
            "SELECT id, SQRT(v) + 1, COALESCE(LN(v), -1) FROM t ORDER BY id",
        );
        assert_eq!(rows[0][1], Value::Null, "[{phase}]");
        assert_eq!(rows[0][2], i(-1), "[{phase}]");
        assert_eq!(rows[1][1], fl(1.0), "[{phase}]");
        assert_eq!(rows[1][2], i(-1), "[{phase}]");
        near(&rows[2][1], 4.0, &format!("[{phase}] SQRT(9) + 1"));
        // 派生表
        let rows = ok(
            db,
            "SELECT id, s FROM (SELECT id, SQRT(v) AS s FROM t) AS x ORDER BY id",
        );
        assert_eq!(rows[0][1], Value::Null, "[{phase}]");
        near(&rows[2][1], 3.0, &format!("[{phase}]"));
        // 非数值参数仍然是类型错误
        for sql in [
            "SELECT SQRT('x')",
            "SELECT SQRT(s) FROM t WHERE id = 1",
            "SELECT LN(s) FROM t WHERE id = 1",
            // 此前 ABS(text) 在 SELECT 里是 NULL，在 SUM(ABS(text)) 里才是错误
            "SELECT ABS(s) FROM t WHERE id = 1",
            "SELECT ABS(s) FROM t",
            "SELECT SUM(ABS(s)) FROM t",
        ] {
            let e = err(db, sql);
            assert!(e.contains("Type error"), "[{phase}] `{sql}`: {e}");
        }
    });
}

#[test]
fn math_functions_mean_the_same_thing_in_where_and_select() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        // 此前 WHERE 里 SQRT(负数) / LN(0) 是 NaN / -inf —— 结果碰巧相同
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE SQRT(v) > 0 ORDER BY id"),
            vec![3, 4],
            "[{phase}]"
        );
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE LN(v) > 0 ORDER BY id"),
            vec![3, 4],
            "[{phase}]"
        );
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE LOG(v) > 0.5 ORDER BY id"),
            vec![3, 4],
            "[{phase}]"
        );
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE SQRT(v) IS NULL ORDER BY id"),
            // SQRT(0) 是 0，不是 NULL
            vec![1],
            "[{phase}]"
        );
        // 此前 WHERE 里 FLOOR / CEIL 给浮点
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE FLOOR(f) = 2 ORDER BY id"),
            vec![4],
            "[{phase}]"
        );
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE CEIL(f) = -1 ORDER BY id"),
            vec![1],
            "[{phase}]"
        );
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE FLOOR(f) > 1 ORDER BY id"),
            vec![3, 4],
            "[{phase}]"
        );
        // 此前 WHERE 里 ROUND 的第二个参数被丢掉: ROUND(2.5, 1) 当成 ROUND(2.5) = 3
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE ROUND(f, 1) = 2.5 ORDER BY id"),
            vec![4],
            "[{phase}]"
        );
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE ROUND(f) = 3 ORDER BY id"),
            // ROUND(2.5) = 3（四舍五入远离零）
            vec![4],
            "[{phase}]"
        );
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE ROUND(f) = -2 ORDER BY id"),
            vec![1],
            "[{phase}]"
        );
        assert_eq!(
            ids(db, "SELECT id FROM t WHERE ABS(v) > 3 ORDER BY id"),
            vec![1, 3, 4],
            "[{phase}]"
        );
        // SELECT 里的类型: FLOOR / CEIL 给整数，ROUND 给浮点
        let rows = ok(db, "SELECT id, FLOOR(f), CEIL(f), ROUND(f), ROUND(v, -1), ABS(v), ABS(f) FROM t ORDER BY id");
        for (row, (floor, ceil, round, round_neg, abs_v)) in rows.iter().zip([
            (i(-2), i(-1), fl(-2.0), i(0), i(4)),
            (i(0), i(0), fl(0.0), i(0), i(0)),
            (i(4), i(4), fl(4.0), i(10), i(9)),
            (i(2), i(3), fl(3.0), i(20), i(16)),
        ]) {
            assert_eq!(row[1], floor, "[{phase}] FLOOR({:?})", row[0]);
            assert_eq!(row[2], ceil, "[{phase}] CEIL({:?})", row[0]);
            assert_eq!(row[3], round, "[{phase}] ROUND({:?})", row[0]);
            assert_eq!(row[4], round_neg, "[{phase}] ROUND(v, -1) on {:?}", row[0]);
            assert_eq!(row[5], abs_v, "[{phase}] ABS(v) on {:?}", row[0]);
        }
        assert_eq!(rows[0][6], fl(1.5), "[{phase}] ABS(-1.5)");
    });
}
