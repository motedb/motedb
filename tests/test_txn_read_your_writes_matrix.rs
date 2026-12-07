//! 事务里的读己之写：同一事务内未提交的 INSERT / UPDATE / DELETE 必须对后续
//! 查询可见，结果与 COMMIT 之后再查完全一致。
//!
//! 各条执行路径此前各自读存储：聚合 / GROUP BY / HAVING / 窗口 / DISTINCT /
//! JOIN / MATCH / 子查询走的是只看已提交数据的扫描，事务里查到的是写入之前
//! 的状态 —— `BEGIN; INSERT …; SELECT COUNT(*) FROM t` 少一行，
//! `DELETE` 之后的 `GROUP BY` 还留着被删的组，`WHERE id IN (SELECT …)` 看不到
//! 新插入的行。COMMIT 之后结果才变。
//!
//! 断言方式是性质比对，不手写期望值：对一组覆盖各条路径的查询，逐条比较
//! "事务内的结果"与"提交后的结果"（存储里的已提交数据是参照）；并确认事务内
//! 的结果确实有别于事务开始前（否则这个比对什么都不证明）。ROLLBACK 之后
//! 每条查询都回到事务开始前的结果（事务行集的注册不残留）。
//! 数据留在写缓冲 / CHECKPOINT 成段两种布局都覆盖。
//! （`test_txn_read_your_writes.rs` 是更早的一组聚合用例；这里是全路径矩阵。）

use motedb::Database;
use tempfile::TempDir;

fn run(db: &Database, sql: &str) -> Result<Vec<String>, String> {
    let r = db
        .execute(sql)
        .map_err(|e| e.to_string())?
        .materialize()
        .map_err(|e| e.to_string())?;
    match r.select_rows() {
        Some((_, rows)) => Ok(rows.iter().map(|r| format!("{r:?}")).collect()),
        None => Err("not a select".to_string()),
    }
}

/// 一条查询的结果快照：行内容（带 ORDER BY 的保持顺序，其余排序后比较）。
fn snapshot(db: &Database, sql: &str) -> String {
    match run(db, sql) {
        Ok(mut lines) => {
            if !sql.contains("ORDER BY") {
                lines.sort();
            }
            lines.join(" ; ")
        }
        Err(e) => format!("error: {e}"),
    }
}

/// 覆盖各条执行路径的查询：普通扫描、投影表达式、DISTINCT、LIKE、全表聚合、
/// 复合聚合、FIRST/LAST、时间列聚合、GROUP BY / HAVING（含别名、序号、键不在
/// SELECT 里）、子查询（标量 / 相关 EXISTS / IN）、窗口、UNION、自连接、
/// MATCH、主键点查、CTE、派生表、两表 JOIN + 聚合。
const QUERIES: &[&str] = &[
    "SELECT * FROM t ORDER BY id",
    "SELECT id, UPPER(s) FROM t ORDER BY id LIMIT 5 OFFSET 3",
    "SELECT * FROM t WHERE g > 1 ORDER BY id DESC",
    "SELECT DISTINCT g FROM t ORDER BY g",
    "SELECT DISTINCT g FROM t",
    "SELECT DISTINCT g, flag FROM t",
    "SELECT id, v * 2 AS d FROM t WHERE s LIKE 'x%' ORDER BY d DESC, id LIMIT 6",
    "SELECT id FROM t ORDER BY id LIMIT 3",
    "SELECT COUNT(*), SUM(v), MIN(v), MAX(v), AVG(v) FROM t",
    "SELECT COUNT(*) FROM t WHERE g > 1",
    "SELECT SUM(v) + 1 FROM t",
    "SELECT COALESCE(SUM(v), 0) FROM t",
    "SELECT COUNT(*) AS n, SUM(v) FROM t",
    "SELECT FIRST(v, id), LAST(v, id) FROM t",
    "SELECT MIN(ts), MAX(ts), MIN(d), MAX(d) FROM t",
    "SELECT COUNT(DISTINCT g) FROM t",
    "SELECT STDDEV(v), VARIANCE(v) FROM t",
    "SELECT g, COUNT(*) FROM t GROUP BY g",
    "SELECT g, SUM(v) FROM t WHERE id > 5 GROUP BY g",
    "SELECT g, COUNT(*) FROM t GROUP BY g HAVING COUNT(*) > 2",
    "SELECT g, COUNT(*) AS n FROM t GROUP BY g HAVING n > 2",
    "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY COUNT(*) DESC, g LIMIT 3",
    "SELECT COUNT(*) FROM t GROUP BY g",
    "SELECT g % 2 AS p, COUNT(*) FROM t GROUP BY g % 2",
    "SELECT ts, COUNT(*) FROM t GROUP BY ts",
    "SELECT d, COUNT(*) FROM t GROUP BY d",
    "SELECT flag, COUNT(*) FROM t GROUP BY flag",
    "SELECT g, COUNT(*) FROM t GROUP BY g ORDER BY 2 DESC, 1",
    "SELECT g FROM t GROUP BY g",
    "SELECT id FROM t WHERE v > (SELECT AVG(v) FROM t) ORDER BY id",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS x WHERE x.id = t.id + 1 AND x.g > 1) ORDER BY id",
    "SELECT id FROM t WHERE g IN (SELECT g FROM t WHERE v > 20) ORDER BY id",
    "SELECT id FROM t WHERE v IN (SELECT v FROM t WHERE v < 10) ORDER BY id",
    "SELECT id, (SELECT COUNT(*) FROM t) AS n FROM t ORDER BY id LIMIT 3",
    "SELECT id, SUM(v) OVER (PARTITION BY g) FROM t ORDER BY id",
    "SELECT id FROM t WHERE g = 1 UNION SELECT id FROM t WHERE g = 2 ORDER BY id",
    "SELECT a.id, b.id FROM t a JOIN t b ON a.id = b.id - 1 ORDER BY a.id",
    "SELECT id, s FROM t WHERE MATCH(s, 'x1') ORDER BY id",
    "SELECT id FROM t WHERE g = 1 AND id = 3",
    "SELECT 1 FROM t WHERE id = 3 AND g > 0",
    "SELECT id FROM t WHERE id BETWEEN 3 AND 9 ORDER BY id",
    "SELECT g, AVG(v) FROM t GROUP BY g HAVING AVG(v) > 10 ORDER BY g",
    "SELECT COUNT(*) FROM t WHERE flag = true",
    "SELECT MAX(v) FROM t WHERE ts > '2024-01-02 00:00:00'",
    "SELECT COUNT(*) FROM u",
    "SELECT g, SUM(w) FROM u GROUP BY g",
    "SELECT t.id, u.w FROM t JOIN u ON t.id = u.id ORDER BY t.id",
    "SELECT t.g, SUM(w) FROM t JOIN u ON t.id = u.id GROUP BY t.g",
    "SELECT a.id, b.id FROM u a JOIN u b ON a.id = b.id + 1 ORDER BY a.id",
    "SELECT id FROM t WHERE id IN (SELECT id FROM u WHERE w > 5) ORDER BY id",
    "SELECT COUNT(*) FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.id = t.id)",
    "SELECT id FROM t UNION ALL SELECT id FROM u ORDER BY id",
    "SELECT __row_id__, id FROM t ORDER BY id LIMIT 3",
    "WITH c AS (SELECT g, COUNT(*) AS n FROM t GROUP BY g) SELECT * FROM c ORDER BY g",
    "SELECT * FROM (SELECT g, SUM(v) AS s FROM t GROUP BY g) d ORDER BY g",
    "SELECT id, s FROM t WHERE MATCH(s, 'x1 OR zz') ORDER BY id",
    "SELECT COUNT(*) FROM t WHERE MATCH(s, 'x1')",
    "SELECT g, COUNT(*) FROM t WHERE MATCH(s, 'x1') GROUP BY g",
    "SELECT id, v FROM t WHERE g = 1 ORDER BY v DESC, id LIMIT 3",
    "SELECT MAX(v) FROM t GROUP BY g ORDER BY MAX(v) DESC, g LIMIT 2",
    "SELECT g, COUNT(DISTINCT v) FROM t GROUP BY g",
    "SELECT SUM(v) / COUNT(*) FROM t",
    "SELECT SUM(v + 1) FROM t",
    "SELECT g, SUM(CASE WHEN v > 20 THEN 1 ELSE 0 END) FROM t GROUP BY g",
    "SELECT UPPER(s) AS k, COUNT(*) FROM t GROUP BY k",
    "SELECT g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC) AS rn FROM t",
    "SELECT DISTINCT t.g, u.g FROM t JOIN u ON t.id = u.id",
    // 主键点查路径（单行取回 + 聚合）
    "SELECT COUNT(*) FROM t WHERE id = 3",
    "SELECT COUNT(*), SUM(v) FROM t WHERE id = 35",
    "SELECT SUM(v) FROM t WHERE id = 100",
    "SELECT v FROM t WHERE id = 100",
    "SELECT g, v FROM t WHERE id = 3 AND g > 0",
    "SELECT * FROM t WHERE id = 1",
    "SELECT id, v * 2 FROM t WHERE id = 4 AND g > 0",
    // LATEST BY（时间戳列带 NULL）
    "SELECT id, g, ts, v FROM t LATEST BY g",
    "SELECT g, v FROM t LATEST BY g ORDER BY g",
    "SELECT COUNT(*) FROM (SELECT id FROM t LATEST BY g) x",
    "SELECT id, s FROM t WHERE MATCH(s, 'x1') LATEST BY g",
    // 集合运算: 分支里带聚合 / 分组 / DISTINCT / MATCH，派生表与 CTE 里的 UNION
    "SELECT COUNT(*) FROM t UNION ALL SELECT SUM(v) FROM t",
    "SELECT g, COUNT(*) FROM t GROUP BY g UNION ALL SELECT g, COUNT(*) FROM u GROUP BY g ORDER BY 1, 2",
    "SELECT DISTINCT g FROM t UNION SELECT DISTINCT g FROM u ORDER BY g",
    "SELECT id FROM t INTERSECT SELECT id FROM u ORDER BY id",
    "SELECT id FROM t EXCEPT SELECT id FROM u ORDER BY id",
    "SELECT SUM(n) FROM (SELECT g, COUNT(*) AS n FROM t GROUP BY g UNION ALL SELECT g, COUNT(*) FROM u GROUP BY g) x",
    "SELECT g, SUM(n) FROM (SELECT g, COUNT(*) AS n FROM t GROUP BY g UNION ALL SELECT g, COUNT(*) FROM u GROUP BY g) x GROUP BY g ORDER BY g",
    "WITH a AS (SELECT g, COUNT(*) AS n FROM t GROUP BY g) SELECT SUM(n) FROM a",
    "WITH a AS (SELECT id FROM t UNION ALL SELECT id FROM u) SELECT COUNT(*), MAX(id) FROM a",
    "SELECT COUNT(*) FROM t WHERE v > 10 UNION ALL SELECT COUNT(*) FROM t WHERE MATCH(s, 'x1')",
    "SELECT id FROM t WHERE g = 1 UNION ALL SELECT id FROM t WHERE id > 30 ORDER BY id",
];

fn setup() -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT, s TEXT, ts TIMESTAMP, d DATE, flag BOOLEAN)")
        .unwrap();
    for id in 0..40 {
        let s = if id % 4 == 0 {
            "NULL".to_string()
        } else {
            format!("'x{}'", id % 3)
        };
        let ts = if id % 6 == 0 {
            "NULL".to_string()
        } else {
            format!("'2024-01-{:02} {:02}:30:00'", id % 28 + 1, id % 24)
        };
        let d = if id % 7 == 0 {
            "NULL".to_string()
        } else {
            format!("'2024-0{}-15'", id % 9 + 1)
        };
        let f = if id % 5 == 0 {
            "NULL".to_string()
        } else {
            (id % 2 == 0).to_string()
        };
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, {}, {}, {s}, {ts}, {d}, {f})",
            id % 5,
            (id * 7) % 40
        ))
        .unwrap();
    }
    db.execute("CREATE TABLE u (id INT PRIMARY KEY, g INT, w INT, s TEXT)")
        .unwrap();
    for id in 0..30 {
        db.execute(&format!(
            "INSERT INTO u VALUES ({id}, {}, {}, '{}')",
            id % 3,
            (id * 11) % 17,
            ["us", "eu", "ap"][id % 3]
        ))
        .unwrap();
    }
    (db, dir)
}

/// (场景名, 事务内的写操作)
fn scenarios() -> Vec<(&'static str, Vec<&'static str>)> {
    vec![
        (
            "all",
            vec![
                "INSERT INTO t VALUES (100, 7, 3, 'new', '2024-06-01 10:00:00', '2024-06-01', true)",
                "INSERT INTO t VALUES (101, 7, 30, NULL, NULL, NULL, false)",
                "UPDATE t SET v = v + 1000, g = 4 WHERE id < 5",
                "DELETE FROM t WHERE id >= 35",
                "INSERT INTO u VALUES (100, 9, 1, 'new')",
                "UPDATE u SET w = w * 10 WHERE id < 4",
                "DELETE FROM u WHERE id >= 30",
            ],
        ),
        (
            "insert",
            vec![
                "INSERT INTO t VALUES (102, 0, 5, 'x1', '2024-07-01 00:00:00', '2024-07-01', NULL)",
                "INSERT INTO u VALUES (101, 0, 7, 'x1')",
            ],
        ),
        ("update", vec!["UPDATE t SET s = 'zz', flag = false WHERE id % 9 = 1"]),
        (
            "delete",
            vec!["DELETE FROM t WHERE id % 11 = 3", "DELETE FROM u WHERE id % 7 = 2"],
        ),
    ]
}

/// 矩阵里只读 u 的查询（改 t 的场景里它们的结果不变）。
const U_ONLY: &[&str] = &[
    "SELECT COUNT(*) FROM u",
    "SELECT g, SUM(w) FROM u GROUP BY g",
    "SELECT a.id, b.id FROM u a JOIN u b ON a.id = b.id + 1 ORDER BY a.id",
];

/// 场景名 → 该场景里"结果必须有别于事务开始前"的读 t 查询的最少条数。
/// 比对"事务内 == 提交后"只有在事务内确实看到了写入时才有意义，所以每个场景
/// 都数一下有多少条查询的结果变了（阈值取得比实测值低不少）。
fn min_changed(scenario: &str) -> usize {
    match scenario {
        "all" => 30,
        "insert" => 12,
        "update" => 8,
        "delete" => 12,
        _ => 0,
    }
}

/// 逐场景、逐布局跑一遍；返回所有"事务内 ≠ 提交后"的查询。
fn compare_in_txn_with_committed(db: &Database, layouts: &[&str]) -> (usize, Vec<String>) {
    let mut mismatches = Vec::new();
    let mut checked = 0usize;
    for layout in layouts {
        for (sname, writes) in scenarios() {
            if *layout == "ckpt" {
                db.execute("CHECKPOINT").unwrap();
            }
            let before: Vec<String> = QUERIES.iter().map(|q| snapshot(db, q)).collect();
            db.execute("BEGIN").unwrap();
            for w in &writes {
                db.execute(w).unwrap();
            }
            let in_txn: Vec<String> = QUERIES.iter().map(|q| snapshot(db, q)).collect();
            db.execute("COMMIT").unwrap();
            let t_changed = writes
                .iter()
                .any(|w| w.contains(" t ") || w.contains("INTO t"));
            let mut changed = 0usize;
            for (q, (b, i)) in QUERIES.iter().zip(before.iter().zip(in_txn.iter())) {
                let after = snapshot(db, q);
                checked += 1;
                if &after != i {
                    mismatches.push(format!(
                        "[{layout}/{sname}] {q}\n   in-txn: {i}\n   after COMMIT: {after}"
                    ));
                }
                if t_changed && !U_ONLY.contains(q) && i != b {
                    changed += 1;
                }
            }
            if t_changed {
                eprintln!("[{layout}/{sname}] {changed} queries changed in-txn");
                assert!(
                    changed >= min_changed(sname),
                    "[{layout}/{sname}] only {changed} queries saw the in-transaction writes"
                );
            }
        }
    }
    (checked, mismatches)
}

#[test]
fn in_txn_reads_match_committed_state_in_the_write_buffer() {
    let (db, _dir) = setup();
    let (checked, mismatches) = compare_in_txn_with_committed(&db, &["buffer"]);
    assert_eq!(checked, QUERIES.len() * 4);
    assert!(
        mismatches.is_empty(),
        "{} of {checked} in-transaction results differ from after COMMIT:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

#[test]
fn in_txn_reads_match_committed_state_with_checkpointed_segments() {
    let (db, _dir) = setup();
    let (checked, mismatches) = compare_in_txn_with_committed(&db, &["ckpt"]);
    assert_eq!(checked, QUERIES.len() * 4);
    assert!(
        mismatches.is_empty(),
        "{} of {checked} in-transaction results differ from after COMMIT:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

/// 每条查询各自作为"写入之后的第一条语句"。上面的矩阵按固定顺序在同一个事务里
/// 跑完全部查询，一条查询排在后面时，前面的查询可能已经改变了存储状态（刷写
/// 缓冲等），它就走不到叠加行集那条路 —— 紧跟在写入之后执行才是最严格的形态。
/// `SELECT id, s FROM t WHERE MATCH(s, 'x1')` 紧跟 INSERT 执行时曾报
/// "Table '__mote_txn_overlay_N' not found"，排在第 60 多位就碰巧不报。
#[test]
fn each_query_as_the_first_statement_after_the_writes() {
    let mut mismatches = Vec::new();
    let mut checked = 0usize;
    for layout in ["buffer", "ckpt"] {
        for (sname, writes) in scenarios() {
            // 参照: 同一份数据、同样的写入，提交之后的结果
            let (ref_db, _dir) = setup();
            if layout == "ckpt" {
                ref_db.execute("CHECKPOINT").unwrap();
            }
            ref_db.execute("BEGIN").unwrap();
            for w in &writes {
                ref_db.execute(w).unwrap();
            }
            ref_db.execute("COMMIT").unwrap();
            let after: Vec<String> = QUERIES.iter().map(|q| snapshot(&ref_db, q)).collect();

            // 全新的库: 每条查询在自己的事务里都是第一条语句，看完即 ROLLBACK
            let (db, _dir) = setup();
            if layout == "ckpt" {
                db.execute("CHECKPOINT").unwrap();
            }
            for (q, want) in QUERIES.iter().zip(after.iter()) {
                db.execute("BEGIN").unwrap();
                for w in &writes {
                    db.execute(w).unwrap();
                }
                let got = snapshot(&db, q);
                db.execute("ROLLBACK").unwrap();
                checked += 1;
                if &got != want {
                    mismatches.push(format!(
                        "[{layout}/{sname}] {q}\n   first in txn: {got}\n   after COMMIT: {want}"
                    ));
                }
            }
        }
    }
    assert_eq!(checked, QUERIES.len() * 4 * 2);
    assert!(
        mismatches.is_empty(),
        "{} of {checked} first-in-transaction results differ from after COMMIT:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

#[test]
fn rollback_restores_every_query_to_the_pre_transaction_result() {
    let (db, _dir) = setup();
    let mut leaks = Vec::new();
    let mut checked = 0usize;
    for layout in ["buffer", "ckpt"] {
        if layout == "ckpt" {
            db.execute("CHECKPOINT").unwrap();
        }
        let before: Vec<String> = QUERIES.iter().map(|q| snapshot(&db, q)).collect();
        db.execute("BEGIN").unwrap();
        for w in [
            "INSERT INTO t VALUES (200, 8, 1, NULL, NULL, NULL, true)",
            "UPDATE u SET w = 0",
            "DELETE FROM t WHERE id < 3",
        ] {
            db.execute(w).unwrap();
        }
        // 事务内确实看到了这些写入（否则下面的"回到从前"什么都证明不了）
        let in_txn_count = snapshot(&db, "SELECT COUNT(*) FROM t");
        db.execute("ROLLBACK").unwrap();
        for (q, b) in QUERIES.iter().zip(before.iter()) {
            let after = snapshot(&db, q);
            checked += 1;
            if &after != b {
                leaks.push(format!(
                    "[{layout}] {q}\n   before: {b}\n   after ROLLBACK: {after}"
                ));
            }
        }
        let after_count = snapshot(&db, "SELECT COUNT(*) FROM t");
        assert_ne!(
            in_txn_count, after_count,
            "[{layout}] the rolled-back DELETE was not visible in-txn"
        );
    }
    assert_eq!(checked, QUERIES.len() * 2);
    assert!(
        leaks.is_empty(),
        "{} of {checked} queries differ after ROLLBACK:\n{}",
        leaks.len(),
        leaks.join("\n")
    );
}

/// 事务里 COMMIT 把写操作追加进写缓冲；之后的查询与重新打开数据库后一致
/// （提交后的状态对后续事务同样可见）。
#[test]
fn state_after_commit_is_stable_across_reopen_and_further_transactions() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("stable.mote");
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT)")
        .unwrap();
    for id in 0..20 {
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, {}, {})",
            id % 4,
            id * 3
        ))
        .unwrap();
    }
    let q = "SELECT g, COUNT(*), SUM(v) FROM t GROUP BY g ORDER BY g";
    let baseline = snapshot(&db, q);
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO t VALUES (100, 9, 7)").unwrap();
    db.execute("UPDATE t SET g = 9 WHERE id < 4").unwrap();
    db.execute("DELETE FROM t WHERE id >= 16").unwrap();
    let in_txn = snapshot(&db, q);
    assert_ne!(in_txn, baseline, "in-txn GROUP BY did not see the writes");
    db.execute("COMMIT").unwrap();
    let after = snapshot(&db, q);
    assert_eq!(in_txn, after);
    drop(db);
    let db = Database::open(&path).unwrap();
    assert_eq!(snapshot(&db, q), after, "after reopen");
    // 第二个事务里再做一次：与再次提交后一致
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE t SET g = 1 WHERE g = 9").unwrap();
    let in_txn2 = snapshot(&db, q);
    db.execute("COMMIT").unwrap();
    assert_eq!(in_txn2, snapshot(&db, q));
}
