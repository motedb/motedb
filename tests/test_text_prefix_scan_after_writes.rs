//! `WHERE s LIKE 'x%'`（TEXT 前缀）走的是列存段上的前缀下推扫描
//! (`ColSegmentStore::scan_row_indices_prefix`)，不经过通用路径的逐行过滤。
//! 此前它在两种布局下返回错误的行：
//!
//! * **写缓冲非空**：扫描只看已有的段，缓冲里的新版本 / 墓碑不可见 ——
//!   UPDATE / DELETE / INSERT 之后（含事务 COMMIT 之后）结果停在写入之前；
//! * **两个以上的段**：按"旧段 → 新段"的顺序、先见者胜 —— UPDATE 之后返回
//!   更新前的旧值，DELETE 的行原样复活。
//!
//! 每一步写入之后都把查询结果与测试里维护的行模型逐行比对；三种刷盘布局
//! （只进缓冲 / 写前刷盘 / 写后刷盘）都要对。
#![allow(clippy::type_complexity, clippy::too_many_arguments)]

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

/// (id, g, s)
type Model = Vec<(i64, i64, Option<String>)>;

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Integer(i) => i.to_string(),
        Value::Text(t) => t.to_string(),
        other => format!("{other:?}"),
    }
}

fn rows(db: &Database, sql: &str) -> Vec<String> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (_, rows) = r.select_rows().unwrap();
    rows.iter()
        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join("|"))
        .collect()
}

fn like_x(s: &Option<String>) -> bool {
    s.as_deref().is_some_and(|s| s.starts_with('x'))
}

/// 查询集合 → 期望结果（按 id 升序；无 ORDER BY 的查询也按 id 升序给出，
/// 测试里排序后比较）。
fn expected(model: &Model) -> Vec<(&'static str, Vec<String>)> {
    let mut m = model.clone();
    m.sort_by_key(|r| r.0);
    let ids = |pred: &dyn Fn(&(i64, i64, Option<String>)) -> bool| -> Vec<String> {
        m.iter()
            .filter(|r| pred(r))
            .map(|r| r.0.to_string())
            .collect()
    };
    let pairs = |pred: &dyn Fn(&(i64, i64, Option<String>)) -> bool| -> Vec<String> {
        m.iter()
            .filter(|r| pred(r))
            .map(|r| format!("{}|{}", r.0, r.2.as_deref().unwrap_or("NULL")))
            .collect()
    };
    let x_rows: Vec<(i64, i64, Option<String>)> =
        m.iter().filter(|r| like_x(&r.2)).cloned().collect();
    vec![
        (
            "SELECT id, s FROM t WHERE s LIKE 'x%' ORDER BY id",
            pairs(&|r| like_x(&r.2)),
        ),
        ("SELECT id FROM t WHERE s LIKE 'x%'", ids(&|r| like_x(&r.2))),
        (
            "SELECT id FROM t WHERE s LIKE 'x1%'",
            ids(&|r| r.2.as_deref().is_some_and(|s| s.starts_with("x1"))),
        ),
        (
            "SELECT COUNT(*) FROM t WHERE s LIKE 'x%'",
            vec![x_rows.len().to_string()],
        ),
        (
            "SELECT COUNT(*), SUM(id) FROM t WHERE s LIKE 'x%'",
            vec![format!(
                "{}|{}",
                x_rows.len(),
                x_rows.iter().map(|r| r.0).sum::<i64>()
            )],
        ),
        (
            "SELECT g, COUNT(*) FROM t WHERE s LIKE 'x%' GROUP BY g ORDER BY g",
            {
                let mut gs: Vec<i64> = x_rows.iter().map(|r| r.1).collect();
                gs.sort_unstable();
                gs.dedup();
                gs.iter()
                    .map(|g| format!("{}|{}", g, x_rows.iter().filter(|r| r.1 == *g).count()))
                    .collect()
            },
        ),
        (
            "SELECT id FROM t WHERE s LIKE 'x%' AND g = 1 ORDER BY id",
            ids(&|r| like_x(&r.2) && r.1 == 1),
        ),
        (
            "SELECT id FROM t WHERE s LIKE 'x%' ORDER BY id DESC LIMIT 4",
            x_rows
                .iter()
                .rev()
                .take(4)
                .map(|r| r.0.to_string())
                .collect(),
        ),
        // NOT LIKE 对 NULL 是 UNKNOWN: s 为 NULL 的行不返回
        (
            "SELECT id FROM t WHERE s NOT LIKE 'x%' ORDER BY id",
            ids(&|r| r.2.as_deref().is_some_and(|s| !s.starts_with('x'))),
        ),
        (
            "SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM t WHERE s LIKE 'x%'",
            vec![format!(
                "{}|{}|{}|{}",
                x_rows.len(),
                x_rows.iter().map(|r| r.0).sum::<i64>(),
                x_rows.iter().map(|r| r.0).min().unwrap_or(0),
                x_rows.iter().map(|r| r.0).max().unwrap_or(0)
            )],
        ),
        (
            "SELECT s, COUNT(*) FROM t WHERE s LIKE 'x%' GROUP BY s ORDER BY s",
            {
                let mut ss: Vec<String> = x_rows.iter().filter_map(|r| r.2.clone()).collect();
                ss.sort();
                ss.dedup();
                ss.iter()
                    .map(|s| {
                        format!(
                            "{}|{}",
                            s,
                            x_rows.iter().filter(|r| r.2.as_deref() == Some(s)).count()
                        )
                    })
                    .collect()
            },
        ),
        (
            "SELECT id FROM t WHERE s LIKE 'x9%' ORDER BY id",
            ids(&|r| r.2.as_deref().is_some_and(|s| s.starts_with("x9"))),
        ),
        (
            "SELECT id FROM t WHERE s LIKE 'x%' AND id > 20 ORDER BY id DESC LIMIT 3",
            x_rows
                .iter()
                .filter(|r| r.0 > 20)
                .rev()
                .take(3)
                .map(|r| r.0.to_string())
                .collect(),
        ),
    ]
}

fn check(db: &Database, model: &Model, step: &str) {
    for (sql, want) in expected(model) {
        let mut got = rows(db, sql);
        if !sql.contains("ORDER BY") {
            got.sort();
        }
        let mut want = want;
        if !sql.contains("ORDER BY") {
            want.sort();
        }
        assert_eq!(got, want, "[{step}] {sql}");
    }
}

fn apply(db: &Database, model: &mut Model, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    // 模型按 SQL 的语义手动维护
    if sql.starts_with("UPDATE t SET s = 'zz' WHERE id % 5 = 1") {
        for r in model.iter_mut() {
            if r.0 % 5 == 1 {
                r.2 = Some("zz".into());
            }
        }
    } else if sql.starts_with("UPDATE t SET s = 'x9' WHERE id % 6 = 2") {
        for r in model.iter_mut() {
            if r.0 % 6 == 2 {
                r.2 = Some("x9".into());
            }
        }
    } else if sql.starts_with("UPDATE t SET g = g + 1 WHERE s LIKE 'x%'") {
        for r in model.iter_mut() {
            if like_x(&r.2) {
                r.1 += 1;
            }
        }
    } else if sql.starts_with("UPDATE t SET s = NULL WHERE id % 13 = 4") {
        for r in model.iter_mut() {
            if r.0 % 13 == 4 {
                r.2 = None;
            }
        }
    } else if sql.starts_with("DELETE FROM t WHERE id % 11 = 3") {
        model.retain(|r| r.0 % 11 != 3);
    } else if sql.starts_with("INSERT INTO t VALUES") {
        // INSERT INTO t VALUES (60, 0, 'x60'), (61, 1, NULL), …
        let body = &sql[sql.find("VALUES").unwrap() + "VALUES".len()..];
        for tuple in body
            .split("),")
            .map(|t| t.trim_matches(|c| c == ' ' || c == '(' || c == ')'))
        {
            let mut parts = tuple.splitn(3, ',').map(|p| p.trim());
            let id: i64 = parts.next().unwrap().parse().unwrap();
            let g: i64 = parts.next().unwrap().parse().unwrap();
            let s = parts.next().unwrap().trim_matches('\'').to_string();
            let s = if s == "NULL" { None } else { Some(s) };
            model.push((id, g, s));
        }
    } else {
        panic!("model has no rule for {sql}");
    }
}

const WRITES: &[&str] = &[
    "UPDATE t SET s = 'zz' WHERE id % 5 = 1",
    "UPDATE t SET s = 'x9' WHERE id % 6 = 2",
    "DELETE FROM t WHERE id % 11 = 3",
    "INSERT INTO t VALUES (60, 0, 'x60'), (61, 1, NULL), (62, 2, 'y62'), (63, 0, 'x1'), (64, 5, 'x9')",
    "UPDATE t SET g = g + 1 WHERE s LIKE 'x%'",
    "UPDATE t SET s = NULL WHERE id % 13 = 4",
];

/// `flush`: "never"（全部留在写缓冲）/ "before"（每次写入前 CHECKPOINT，写入落在
/// 已有一个段之上的缓冲里）/ "after"（每次写入后 CHECKPOINT，表有多段）。
fn run_layout(flush: &str) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, s TEXT)")
        .unwrap();
    let mut model: Model = Vec::new();
    for id in 0..50i64 {
        let s = if id % 4 == 0 {
            None
        } else if id % 7 == 0 {
            Some("y2".to_string())
        } else {
            Some(format!("x{}", id % 3))
        };
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, {}, {})",
            id % 3,
            s.as_deref()
                .map(|s| format!("'{s}'"))
                .unwrap_or_else(|| "NULL".into())
        ))
        .unwrap();
        model.push((id, id % 3, s));
    }
    if flush != "never" {
        db.execute("CHECKPOINT").unwrap();
    }
    check(&db, &model, &format!("{flush}/initial"));
    for (i, w) in WRITES.iter().enumerate() {
        if flush == "before" {
            db.execute("CHECKPOINT").unwrap();
        }
        apply(&db, &mut model, w);
        check(&db, &model, &format!("{flush}/write {i}: {w}"));
        if flush == "after" {
            db.execute("CHECKPOINT").unwrap();
            check(&db, &model, &format!("{flush}/write {i} checkpointed"));
        }
    }
    // 最后再刷一次盘：段里的结果与缓冲里的一致
    db.execute("CHECKPOINT").unwrap();
    check(&db, &model, &format!("{flush}/final checkpoint"));
}

#[test]
fn like_prefix_scan_matches_model_in_the_write_buffer() {
    run_layout("never");
}

#[test]
fn like_prefix_scan_matches_model_with_one_segment_plus_buffer() {
    run_layout("before");
}

#[test]
fn like_prefix_scan_matches_model_across_segments() {
    run_layout("after");
}

/// 事务里 COMMIT 把写操作追加进写缓冲（不刷盘）：提交后的前缀扫描必须看到它们；
/// 事务内读到的与提交后一致；ROLLBACK 之后与事务开始前一致。
/// `checkpoint`: 开始前先 CHECKPOINT（写入落在已有的段之上）。
fn txn_layout(checkpoint: bool) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, s TEXT)")
        .unwrap();
    let mut model: Model = Vec::new();
    for id in 0..50i64 {
        let s = if id % 4 == 0 {
            None
        } else if id % 7 == 0 {
            Some("y2".to_string())
        } else {
            Some(format!("x{}", id % 3))
        };
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, {}, {})",
            id % 3,
            s.as_deref()
                .map(|s| format!("'{s}'"))
                .unwrap_or_else(|| "NULL".into())
        ))
        .unwrap();
        model.push((id, id % 3, s));
    }
    if checkpoint {
        db.execute("CHECKPOINT").unwrap();
    }
    check(&db, &model, "txn/before");

    // ROLLBACK：前后一致
    db.execute("BEGIN").unwrap();
    for w in WRITES {
        db.execute(w).unwrap();
    }
    db.execute("ROLLBACK").unwrap();
    check(&db, &model, "txn/after rollback");

    // COMMIT：事务内 == 提交后 == 模型
    db.execute("BEGIN").unwrap();
    for w in WRITES {
        apply(&db, &mut model, w);
    }
    let in_txn: Vec<(String, Vec<String>)> = expected(&model)
        .into_iter()
        .map(|(q, _)| (q.to_string(), rows(&db, q)))
        .collect();
    db.execute("COMMIT").unwrap();
    check(&db, &model, "txn/after commit");
    for (q, in_txn_rows) in in_txn {
        let after = rows(&db, &q);
        assert_eq!(
            in_txn_rows, after,
            "in-txn vs after COMMIT (checkpoint={checkpoint}): {q}"
        );
    }
    // 刷盘之后：段里的结果与缓冲里的一致
    db.execute("CHECKPOINT").unwrap();
    check(&db, &model, "txn/after commit + checkpoint");
}

#[test]
fn like_prefix_scan_after_transaction_commit_and_rollback() {
    txn_layout(false);
    txn_layout(true);
}
