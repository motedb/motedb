//! `VECTOR_SEARCH(col, vec, k)` 作为 WHERE 谓词。**默认配置下即可复现**，向量化执行器
//! 开 / 关都一样，已发布的 0.18.6 上同样复现。
//!
//! 0.18.6 上这个写法被一条只查向量索引的旧快路径接手，其余情况一律 0 行（没有索引、
//! 事务里直接报 "Unknown function"）; 解析器把它当成普通函数调用，`LIMIT` 之类的子句
//! 对它不生效。现在它和 `KNN_SEARCH` 解析成同一个节点 —— 两种写法在每种布局下结果
//! 相同: 行在写缓冲里、CHECKPOINT 之后、建了向量索引、带别名、带 ORDER BY / LIMIT、
//! 事务里（看到本事务的写入）。

use motedb::Database;
use tempfile::TempDir;

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (_, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    motedb::types::Value::Integer(i) => i.to_string(),
                    other => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

fn ids(db: &Database, sql: &str) -> Vec<i64> {
    rows(db, sql)
        .iter()
        .map(|r| r[0].parse().unwrap())
        .collect()
}

fn setup(indexed: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE v (id INT PRIMARY KEY, g INT, emb VECTOR(2))")
        .unwrap();
    // 到 [1, 0] 的距离随 id 减小
    let values: Vec<String> = (0..40)
        .map(|i| {
            let x = i as f64 / 40.0;
            format!("({}, {}, '[{}, {}]')", i, i % 3, x, 1.0 - x)
        })
        .collect();
    db.execute(&format!("INSERT INTO v VALUES {}", values.join(", ")))
        .unwrap();
    if indexed {
        db.execute("CREATE VECTOR INDEX vi ON v(emb)").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(3));
    }
    (db, dir)
}

#[test]
fn vector_search_and_knn_search_return_the_same_rows() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        for phase in ["buffer", "checkpoint"] {
            if phase == "checkpoint" {
                db.execute("CHECKPOINT").unwrap();
            }
            let tag = format!("[indexed={indexed} {phase}]");
            let pairs = [
                ("SELECT id FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3)", "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3)"),
                ("SELECT id FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id", "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id"),
                ("SELECT id FROM v WHERE VECTOR_SEARCH(v.emb, [1.0, 0.0], 3) ORDER BY id", "SELECT id FROM v WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 3) ORDER BY id"),
                ("SELECT t.id FROM v t WHERE VECTOR_SEARCH(t.emb, [1.0, 0.0], 3) ORDER BY t.id", "SELECT t.id FROM v t WHERE KNN_SEARCH(t.emb, [1.0, 0.0], 3) ORDER BY t.id"),
                ("SELECT id FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id LIMIT 2", "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id LIMIT 2"),
                ("SELECT COUNT(*) FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3)", "SELECT COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3)"),
                ("SELECT g, COUNT(*) FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 5) GROUP BY g ORDER BY g", "SELECT g, COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 5) GROUP BY g ORDER BY g"),
                ("SELECT id FROM v WHERE NOT VECTOR_SEARCH(emb, [1.0, 0.0], 38) ORDER BY id", "SELECT id FROM v WHERE NOT KNN_SEARCH(emb, [1.0, 0.0], 38) ORDER BY id"),
            ];
            for (vs, knn) in &pairs {
                let a = rows(&db, vs);
                assert_eq!(a, rows(&db, knn), "{tag} {vs} 与 {knn}");
                assert!(!a.is_empty(), "{tag} {vs} 返回 0 行");
            }
            let mut near: Vec<i64> = ids(
                &db,
                "SELECT id FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3)",
            );
            near.sort_unstable();
            assert_eq!(near, vec![37, 38, 39], "{tag} 到 [1, 0] 最近的 3 个");
            assert_eq!(
                rows(
                    &db,
                    "SELECT id FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id LIMIT 2"
                ),
                vec![vec!["37".to_string()], vec!["38".to_string()]],
                "{tag} ORDER BY id LIMIT 2"
            );
            assert_eq!(
                rows(
                    &db,
                    "SELECT COUNT(*) FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3)"
                ),
                vec![vec!["3".to_string()]],
                "{tag} COUNT(*)"
            );
        }
    }
}

#[test]
fn vector_search_inside_transaction_sees_own_writes() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let sqls = [
            "SELECT id FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id",
            "SELECT id FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id LIMIT 2",
            "SELECT COUNT(*) FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 3)",
        ];
        db.execute("BEGIN").unwrap();
        // 100 落在查询点上; 38 改到最远的地方
        db.execute("INSERT INTO v VALUES (100, 9, '[1.0, 0.0]')")
            .unwrap();
        db.execute("UPDATE v SET emb = '[0.0, 1.0]' WHERE id = 38")
            .unwrap();
        let in_txn: Vec<Vec<Vec<String>>> = sqls.iter().map(|s| rows(&db, s)).collect();
        db.execute("COMMIT").unwrap();
        for (s, got) in sqls.iter().zip(in_txn.iter()) {
            assert_eq!(
                *got,
                rows(&db, s),
                "[indexed={indexed}] 事务里的结果与 COMMIT 之后不同: {s}"
            );
        }
        assert_eq!(
            in_txn[0],
            vec![
                vec!["37".to_string()],
                vec!["39".to_string()],
                vec!["100".to_string()]
            ],
            "[indexed={indexed}] 事务里的近 3 个"
        );
        assert_eq!(
            in_txn[1],
            vec![vec!["37".to_string()], vec!["39".to_string()]],
            "[indexed={indexed}] LIMIT 2"
        );
        assert_eq!(
            in_txn[2],
            vec![vec!["3".to_string()]],
            "[indexed={indexed}] COUNT(*)"
        );
    }
}
