//! 很长的运算符链: 逻辑链照常回答, 别的链报错 —— 都不再把栈用光。
//!
//! 括号、一元运算符、CASE 的嵌套在解析时有层数上限（`MAX_RECURSION_DEPTH`）; 运算符链没有:
//! `a OR b OR c …` 在解析里是一个循环, 解析本身不递归, 可它造出来的树是斜的 —— 一千项就是
//! 一千层。之后每一处递归走这棵树的地方（规划、求值、向量化执行器、释放）按层吃栈。0.18.7
//! 和此后的 HEAD 上:
//!
//!     SELECT 1 WHERE 1 = 2 OR 1 = 2 OR …（1000 项）
//!         thread 'main' has overflowed its stack; 进程中止 —— 不是一个错误, 是崩溃
//!     SELECT 1 + 1 + 1 + …（5000 项）        同上
//!
//! 测试线程的栈比主线程小, 两三百项就到头了。
//!
//! 现在: 同一个逻辑运算符的整条链解析时收齐、搭成平衡的树（一千项十层）; 其余运算符链在一层
//! 里最多 50 项, 再长报 "Expression nesting too deep"（与括号同一个错）。长的 `IN (…)`、CASE、
//! 函数参数本来就是平的, 不受影响。
//!
//! 这里前两条在未修改的 0.18.7 上让测试进程中止; 后两条在 0.18.7 上照常求值。

use motedb::Database;
use tempfile::TempDir;

struct Db {
    db: Database,
    _dir: TempDir, // dropped after the database
}

fn db_with_rows(n: i64) -> Db {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    let values: Vec<String> = (1..=n).map(|i| format!("({i}, {i})")).collect();
    for chunk in values.chunks(500) {
        db.execute(&format!("INSERT INTO t VALUES {}", chunk.join(", ")))
            .unwrap();
    }
    Db { db, _dir: dir }
}

fn count(db: &Database, sql: &str) -> i64 {
    let rows = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    match &rows[0][0] {
        motedb::types::Value::Integer(n) => *n,
        other => panic!("{sql}: {other:?}"),
    }
}

/// `id = 2`, `id = 4`, … `id = 2 * terms`, joined with OR.
fn or_chain(terms: usize) -> String {
    (1..=terms)
        .map(|i| format!("id = {}", 2 * i))
        .collect::<Vec<_>>()
        .join(" OR ")
}

#[test]
fn a_long_or_chain_selects_the_rows_it_names() {
    let db = db_with_rows(3000);
    let sql = format!("SELECT COUNT(*) FROM t WHERE {}", or_chain(1500));
    assert_eq!(count(&db.db, &sql), 1500);
    // With an index to choose from and a mix with AND.
    db.db.execute("CREATE INDEX v_idx ON t(v)").unwrap();
    assert_eq!(count(&db.db, &sql), 1500);
    // In an AND, parenthesised as it would have to be written.
    let sql = format!(
        "SELECT COUNT(*) FROM t WHERE ({}) AND v > 1000",
        or_chain(1500)
    );
    // Even ids above 1000: 1002 … 3000.
    assert_eq!(count(&db.db, &sql), 1000);
    // NOT over it, and parenthesised.
    let sql = format!("SELECT COUNT(*) FROM t WHERE NOT ({})", or_chain(2000));
    assert_eq!(count(&db.db, &sql), 3000 - 1500);
}

#[test]
fn a_long_and_chain_selects_the_rows_it_names() {
    let db = db_with_rows(200);
    // `id >= 1 AND id >= 2 AND … AND id >= 150`: the rows from 150 on.
    let chain = (1..=150)
        .map(|i| format!("id >= {i}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    assert_eq!(
        count(&db.db, &format!("SELECT COUNT(*) FROM t WHERE {chain}")),
        51
    );
    let chain = (1..=3000)
        .map(|_| "id >= 1".to_string())
        .collect::<Vec<_>>()
        .join(" AND ");
    assert_eq!(
        count(&db.db, &format!("SELECT COUNT(*) FROM t WHERE {chain}")),
        200
    );
}

#[test]
fn an_arithmetic_chain_too_long_to_walk_is_an_error() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    let chain = vec!["1"; 2000].join(" + ");
    let err = db
        .query(&format!("SELECT {chain}"))
        .expect_err("a chain of 2000 terms must not be evaluated");
    assert!(
        err.to_string().contains("Expression nesting too deep"),
        "{err}"
    );
    let chain = vec!["'a'"; 200].join(" || ");
    let err = db
        .query(&format!("SELECT {chain}"))
        .expect_err("a chain of 200 concatenations must not be evaluated");
    assert!(
        err.to_string().contains("Expression nesting too deep"),
        "{err}"
    );
    // The database goes on.
    assert_eq!(count(&db, "SELECT 40 + 2"), 42);
    db.close().unwrap();
}

/// 守着: 几十项的算术链、拼接链照常求值。
#[test]
fn an_ordinary_arithmetic_chain_evaluates() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    let chain = vec!["1"; 50].join(" + ");
    assert_eq!(count(&db, &format!("SELECT {chain}")), 50);
    let chain = vec!["'x'"; 50].join(" || ");
    let rows = db.query(&format!("SELECT LENGTH({chain})")).unwrap();
    assert!(matches!(rows[0][0], motedb::types::Value::Integer(50)));
    db.close().unwrap();
}
