//! 🔴 SELECT 列表里的表达式，在几条投影路径上静默给出 NULL / 整行。两种执行器
//! 模式下都有，已发布的 0.18.5 上同样复现:
//!
//! * **一元加号**: `SELECT +g FROM t` 每一行都是 NULL。列段投影用位置求值器
//!   求值，它没有一元加号这一臂，报"不认识的表达式"，而投影循环把除零以外的
//!   一切错误掩成 NULL
//! * **同一次掩蔽还吞掉了类型错误**: `SELECT -text_col …` 本该报
//!   "Cannot negate non-numeric value"，结果是整列 NULL
//! * **JOIN 快路径上 SELECT 列表里的表达式一律是 NULL**、列名叫 `expr`:
//!   `SELECT a.x + b.y FROM a JOIN b …`（自连接、多表连接的若干形状）
//! * **非分组查询里引用 SELECT 别名 / 写错的列名**: `SELECT id, g AS w, w * 2 AS d
//!   FROM t` 返回的是整行 —— 3 个列名、每行 5 个值; `SELECT id + 1 FROM t WHERE s
//!   IN (SELECT s FROM t)` 在 1 个列名下每行 3 个值
//! * **一元负号对 NULL 报错**: `-NULL`、`-SUM(v)`（SUM 为 NULL 的组）报
//!   "Cannot negate non-numeric value"; SQL 里 -NULL = NULL。位置求值器对同一
//!   输入返回 NULL —— 同一个运算符两套规则
//!
//! 现在: 一元加号 / 负号两个求值器规则一致（NULL 传播）; 投影里求值出错照常
//! 返回错误，位置求值器不认识的形状交给完整求值器; JOIN 快路径在合并行上求值
//!   SELECT 表达式。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT, f REAL, s TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO t VALUES (1, 1, 2, 1.5, 'a'), (2, NULL, NULL, NULL, NULL), (3, 3, 5, 2.5, 'b')",
    )
    .unwrap();
    (dir, db)
}

type Rows = Vec<Vec<Value>>;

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

fn i(v: i64) -> Value {
    Value::Integer(v)
}

fn fl(v: f64) -> Value {
    Value::Float(v)
}

fn text(v: &str) -> Value {
    Value::text(v.to_string())
}

fn phases(db: &Database, check: impl Fn(&Database, &str)) {
    check(db, "write buffer");
    db.execute("CHECKPOINT").unwrap();
    check(db, "after checkpoint");
    db.execute("CREATE INDEX idx_g ON t (g) USING COLUMN")
        .unwrap();
    check(db, "with a column index");
}

#[test]
fn unary_plus_returns_the_operand() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        assert_eq!(
            ok(db, "SELECT +g, +f, +v + 1 FROM t ORDER BY id"),
            vec![
                vec![i(1), fl(1.5), i(3)],
                vec![Value::Null, Value::Null, Value::Null],
                vec![i(3), fl(2.5), i(6)],
            ],
            "[{phase}]"
        );
        assert_eq!(
            ok(db, "SELECT +g FROM t WHERE id = 1"),
            vec![vec![i(1)]],
            "[{phase}]"
        );
        assert_eq!(
            ok(db, "SELECT * FROM (SELECT +g AS p FROM t) AS x ORDER BY p"),
            // 升序: NULL 在最前
            vec![vec![Value::Null], vec![i(1)], vec![i(3)]],
            "[{phase}]"
        );
    });
}

#[test]
fn unary_minus_propagates_null() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        assert_eq!(
            ok(db, "SELECT -g, -f FROM t ORDER BY id"),
            vec![
                vec![i(-1), fl(-1.5)],
                vec![Value::Null, Value::Null],
                vec![i(-3), fl(-2.5)],
            ],
            "[{phase}]"
        );
        // SUM 为 NULL 的组: -SUM(v) 是 NULL，不是整条查询报错
        assert_eq!(
            ok(
                db,
                "SELECT g, -SUM(v), -MIN(v), -MAX(v) FROM t GROUP BY g ORDER BY g"
            ),
            vec![
                vec![Value::Null; 4],
                vec![i(1), i(-2), i(-2), i(-2)],
                vec![i(3), i(-5), i(-5), i(-5)],
            ],
            "[{phase}]"
        );
        assert_eq!(ok(db, "SELECT -NULL"), vec![vec![Value::Null]], "[{phase}]");
        assert_eq!(
            ok(db, "SELECT -CAST(NULL AS INT)"),
            vec![vec![Value::Null]],
            "[{phase}]"
        );
        assert_eq!(
            ok(db, "SELECT g FROM t GROUP BY g ORDER BY -g, g"),
            vec![vec![Value::Null], vec![i(3)], vec![i(1)]],
            "[{phase}]"
        );
    });
}

#[test]
fn negating_text_is_an_error_not_a_null_column() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        for sql in [
            "SELECT -s FROM t ORDER BY id",
            "SELECT id, -s FROM t",
            "SELECT id, -s FROM t WHERE id = 3",
            "SELECT -s AS n, id FROM t ORDER BY id",
        ] {
            let e = err(db, sql);
            assert!(e.contains("negate"), "[{phase}] `{sql}`: {e}");
        }
    });
}

#[test]
fn expressions_in_the_select_list_of_a_join() {
    let (_dir, db) = setup();
    db.execute("CREATE TABLE u (k INT PRIMARY KEY, amt INT, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO u VALUES (1, 10, 'x'), (3, 30, 'z')")
        .unwrap();
    phases(&db, |db, phase| {
        for (sql, want) in [
            // 自连接（两侧同名的列要带限定: 不带的整条语句报 ambiguous column）
            (
                "SELECT t.id + 1, b.id FROM t JOIN t AS b ON b.id = t.id ORDER BY b.id",
                vec![vec![i(2), i(1)], vec![i(3), i(2)], vec![i(4), i(3)]],
            ),
            (
                "SELECT a.v + b.v, a.id * 2 FROM t AS a JOIN t AS b ON b.id = a.id ORDER BY a.id",
                vec![vec![i(4), i(2)], vec![Value::Null, i(4)], vec![i(10), i(6)]],
            ),
            (
                "SELECT UPPER(a.s) || b.s FROM t AS a JOIN t AS b ON b.id = a.id ORDER BY a.id",
                vec![vec![text("Aa")], vec![Value::Null], vec![text("Bb")]],
            ),
            // 不同表
            (
                "SELECT t.id + u.amt, UPPER(u.name) FROM t JOIN u ON u.k = t.id ORDER BY t.id",
                vec![vec![i(11), text("X")], vec![i(33), text("Z")]],
            ),
            (
                "SELECT ABS(u.amt), 1 + 1, t.id * 2 FROM t JOIN u ON u.k = t.id ORDER BY t.id",
                vec![vec![i(10), i(2), i(2)], vec![i(30), i(2), i(6)]],
            ),
            (
                "SELECT t.id + u.amt FROM t LEFT JOIN u ON u.k = t.id ORDER BY t.id",
                vec![vec![i(11)], vec![Value::Null], vec![i(33)]],
            ),
            (
                "SELECT t.id + u.amt AS s FROM t JOIN u ON u.k = t.id ORDER BY s DESC LIMIT 1",
                vec![vec![i(33)]],
            ),
        ] {
            assert_eq!(ok(db, sql), want, "[{phase}] `{sql}`");
        }
    });
}

/// SELECT 列表里引用别的列的别名、或写错的列名: 是错误，不是整行。
#[test]
fn an_unknown_or_forward_reference_in_the_select_list_is_an_error() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        for sql in [
            "SELECT id, g AS w, w * 2 AS d FROM t",
            "SELECT id, g AS w, w * 2 AS d FROM t ORDER BY id",
            "SELECT id, g AS w, w * 2 AS d FROM t LIMIT 3",
            "SELECT g AS w, UPPER(w) AS d FROM t",
            "SELECT id, nosuch * 2 AS d FROM t",
            "SELECT nosuch + 1 FROM t",
            "SELECT id, nosuch + 1 FROM t WHERE id = 1",
        ] {
            let e = err(db, sql);
            assert!(
                e.contains("not found") || e.contains("ColumnNotFound"),
                "[{phase}] `{sql}`: {e}"
            );
        }
    });
}

/// 此前在 1 个列名下每行 3 个值（整行）。
#[test]
fn projection_with_an_in_subquery_in_where() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        assert_eq!(
            ok(
                db,
                "SELECT id + 1 FROM t WHERE s IN (SELECT s FROM t) ORDER BY id"
            ),
            vec![vec![i(2)], vec![i(4)]],
            "[{phase}]"
        );
        assert_eq!(
            ok(
                db,
                "SELECT id + 1, g FROM t WHERE s IN (SELECT s FROM t) ORDER BY id"
            ),
            vec![vec![i(2), i(1)], vec![i(4), i(3)]],
            "[{phase}]"
        );
    });
}

#[test]
fn projection_errors_are_not_masked_as_null() {
    let (_dir, db) = setup();
    phases(&db, |db, phase| {
        for sql in [
            "SELECT id, 1 / 0 FROM t",
            "SELECT id, 1 / 0 FROM t WHERE id = 1",
            "SELECT id, 1 % 0 FROM t",
        ] {
            let e = err(db, sql);
            assert!(e.to_lowercase().contains("zero"), "[{phase}] `{sql}`: {e}");
        }
    });
}
