//! `WHERE KNN_SEARCH(col, […], k)` 配其他子句时的语义。
//!
//! 这个谓词有一条快路径（`try_vector_knn_fast_path`）: 一次索引取近邻、批量取行、
//! 直接投影 —— 它此前不看语句的形状，凡是 WHERE 恰好是一个裸 `KNN_SEARCH` 就接手:
//!
//! * `ORDER BY` 被忽略 —— `… WHERE KNN_SEARCH(…) ORDER BY id` 返回的仍是距离序;
//! * `OFFSET` 被忽略 —— `LIMIT 2 OFFSET 1` 返回的还是前 2 行;
//! * 聚合与 `GROUP BY` 报 "Aggregate function COUNT not yet implemented";
//! * 窗口函数返回空结果;
//! * 与 `AND` 组合（`KNN_SEARCH(…) AND g = 1`）在默认模式下返回 0 行，在事务里
//!   报错 —— 谓词只能在带行号的物化行上求值，这类语句却被送去了列存扫描。
//!
//! **默认配置下即可复现**，向量化执行器开 / 关都一样，已发布的 0.18.5 上同样复现。
//! 空间谓词（`ST_KNN_3D` …）没有这些问题: 它们按"行号集合的成员判定"求值，集合
//! 每条语句只算一次。现在 `KNN_SEARCH` 走同一套办法，快路径只接手"纯投影 +
//! LIMIT"; 没有向量索引（或图还没建好）时按全表精确近邻算，不再返回 0 行。
//!
//! 期望值由测试里的数据布局直接给出: `emb_i = [i / 40, 1 − i / 40]`，到 `[1, 0]`
//! 的距离随 id 严格递减 —— 最近邻就是 id 最大的那几行。带索引的表与不带索引的
//! 表结果必须相同。

use motedb::Database;
use tempfile::TempDir;

const N: i64 = 40;

fn setup(indexed: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE v (id INT PRIMARY KEY, g INT, emb VECTOR(2))")
        .unwrap();
    let mut values = Vec::new();
    for i in 0..N {
        let x = i as f64 / N as f64;
        values.push(format!("({}, {}, '[{}, {}]')", i, i % 3, x, 1.0 - x));
    }
    db.execute(&format!("INSERT INTO v VALUES {}", values.join(", ")))
        .unwrap();
    if indexed {
        db.execute("CREATE VECTOR INDEX vi ON v(emb)").unwrap();
        // 异步建图
        std::thread::sleep(std::time::Duration::from_secs(3));
    }
    (db, dir)
}

fn run(db: &Database, sql: &str) -> Vec<String> {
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
                .map(|v| format!("{v:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        })
        .collect()
}

/// 不带 ORDER BY 的查询: 行集合相同即可
fn set(db: &Database, sql: &str) -> Vec<String> {
    let mut rows = run(db, sql);
    rows.sort();
    rows
}

fn s(ids: &[i64]) -> Vec<String> {
    ids.iter().map(|i| format!("Integer({i})")).collect()
}

fn check(db: &Database, phase: &str) {
    macro_rules! eq {
        ($got:expr, $want:expr, $what:expr) => {
            assert_eq!($got, $want, "[{phase}] {}", $what)
        };
    }
    // 纯投影（快路径）: 最近 5 行
    eq!(
        set(db, "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 5)"),
        s(&[35, 36, 37, 38, 39]),
        "plain KNN_SEARCH"
    );
    eq!(
        set(
            db,
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) LIMIT 2"
        ),
        s(&[38, 39]),
        "KNN_SEARCH + LIMIT"
    );

    // ORDER BY: 在近邻行集上排
    eq!(
        run(
            db,
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 5) ORDER BY id"
        ),
        s(&[35, 36, 37, 38, 39]),
        "ORDER BY id"
    );
    eq!(
        run(
            db,
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 5) ORDER BY id DESC"
        ),
        s(&[39, 38, 37, 36, 35]),
        "ORDER BY id DESC"
    );
    // g: 34→1 35→2 36→0 37→1 38→2 39→0
    eq!(
        run(
            db,
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) ORDER BY g DESC, id DESC"
        ),
        s(&[38, 35, 37, 34, 39, 36]),
        "ORDER BY g DESC, id DESC"
    );
    // OFFSET
    eq!(
        run(
            db,
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 5) ORDER BY id LIMIT 2 OFFSET 1"
        ),
        s(&[36, 37]),
        "ORDER BY id LIMIT 2 OFFSET 1"
    );

    // DISTINCT
    eq!(
        run(
            db,
            "SELECT DISTINCT g FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) ORDER BY g"
        ),
        s(&[0, 1, 2]),
        "DISTINCT g"
    );

    // 与 AND 组合: 近邻集合 ∩ 其余条件
    eq!(
        run(
            db,
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) AND g = 1 ORDER BY id"
        ),
        s(&[34, 37]),
        "KNN_SEARCH AND g = 1"
    );
    eq!(
        run(
            db,
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) AND g <> 1 ORDER BY id"
        ),
        s(&[35, 36, 38, 39]),
        "KNN_SEARCH AND g <> 1"
    );
    eq!(
        run(
            db,
            "SELECT id FROM v WHERE g = 1 AND KNN_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id"
        ),
        s(&[37]),
        "g = 1 AND KNN_SEARCH (k = 3)"
    );
    // OR / NOT
    eq!(
        run(
            db,
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 2) OR id < 2 ORDER BY id"
        ),
        s(&[0, 1, 38, 39]),
        "KNN_SEARCH OR id < 2"
    );
    eq!(
        run(
            db,
            "SELECT COUNT(*) FROM v WHERE NOT KNN_SEARCH(emb, [1.0, 0.0], 3)"
        ),
        s(&[N - 3]),
        "NOT KNN_SEARCH"
    );

    // 聚合
    eq!(
        run(
            db,
            "SELECT COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6)"
        ),
        s(&[6]),
        "COUNT(*)"
    );
    eq!(
        run(
            db,
            "SELECT COUNT(*), SUM(g), MIN(id), MAX(id) FROM v \
             WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) AND g = 1"
        ),
        vec!["Integer(2), Integer(2), Integer(34), Integer(37)".to_string()],
        "COUNT / SUM / MIN / MAX with AND"
    );
    // 分组 / HAVING
    eq!(
        run(
            db,
            "SELECT g, COUNT(*) AS n FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) \
             GROUP BY g ORDER BY g"
        ),
        vec![
            "Integer(0), Integer(2)",
            "Integer(1), Integer(2)",
            "Integer(2), Integer(2)"
        ],
        "GROUP BY g"
    );
    eq!(
        run(
            db,
            "SELECT g, COUNT(*) AS n FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) \
             GROUP BY g HAVING n >= 2 ORDER BY g"
        ),
        vec![
            "Integer(0), Integer(2)",
            "Integer(1), Integer(2)",
            "Integer(2), Integer(2)"
        ],
        "GROUP BY g HAVING"
    );

    // 窗口函数
    eq!(
        run(
            db,
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM v \
             WHERE KNN_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id"
        ),
        vec![
            "Integer(37), Integer(1)",
            "Integer(38), Integer(2)",
            "Integer(39), Integer(3)"
        ],
        "ROW_NUMBER()"
    );

    // SELECT 里的表达式、表别名、派生表
    eq!(
        run(
            db,
            "SELECT id, g * 10 AS gg FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 2) ORDER BY id"
        ),
        vec!["Integer(38), Integer(20)", "Integer(39), Integer(0)"],
        "expression in SELECT"
    );
    eq!(
        run(
            db,
            "SELECT t.id FROM v AS t WHERE KNN_SEARCH(t.emb, [1.0, 0.0], 4) ORDER BY t.id"
        ),
        s(&[36, 37, 38, 39]),
        "table alias"
    );
    eq!(
        run(
            db,
            "SELECT COUNT(*) FROM (SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 4)) x"
        ),
        s(&[4]),
        "KNN_SEARCH in a derived table"
    );
}

/// 近邻行集上的每个子句都照常生效; 带索引与不带索引、写缓冲与 CHECKPOINT 之后
/// 结果相同。
#[test]
fn clauses_on_top_of_knn_search() {
    for indexed in [true, false] {
        let (db, _dir) = setup(indexed);
        check(
            &db,
            if indexed {
                "indexed/buffer"
            } else {
                "no-index/buffer"
            },
        );
        db.execute("CHECKPOINT").unwrap();
        check(
            &db,
            if indexed {
                "indexed/checkpoint"
            } else {
                "no-index/checkpoint"
            },
        );
    }
}

/// 事务里的读己之写: 行数据取未提交的版本，近邻集合在叠加了本事务写入的行集上
/// 算 —— 新插入的行、改过向量的行照常参与，删掉的行不参与; 与 COMMIT 之后一致。
/// 此前事务里的 `KNN_SEARCH` 读已提交的索引和已提交的行。不带 ORDER BY 时近邻行
/// 由近到远出（与非事务的快路径同一个出序）。
#[test]
fn knn_search_with_other_clauses_in_a_transaction() {
    for indexed in [true, false] {
        let (db, _dir) = setup(indexed);
        db.execute("CHECKPOINT").unwrap();
        let q1 = "SELECT id, g FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3) AND g = 9 ORDER BY id";
        let q2 = "SELECT COUNT(*), SUM(g) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3)";
        let q3 =
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 4) ORDER BY id LIMIT 2 OFFSET 1";
        assert_eq!(
            run(&db, q1),
            Vec::<String>::new(),
            "no g = 9 before the transaction"
        );

        db.execute("BEGIN").unwrap();
        db.execute("UPDATE v SET g = 9 WHERE id = 39").unwrap();
        db.execute("DELETE FROM v WHERE id = 0").unwrap();
        let in_txn = [run(&db, q1), run(&db, q2), run(&db, q3)];
        assert_eq!(
            in_txn[0],
            vec!["Integer(39), Integer(9)".to_string()],
            "in-txn: the UPDATE is visible"
        );
        assert_eq!(
            in_txn[1],
            vec!["Integer(3), Integer(12)".to_string()],
            "in-txn: COUNT / SUM"
        );
        assert_eq!(in_txn[2], s(&[37, 38]), "in-txn: ORDER BY + OFFSET");
        db.execute("COMMIT").unwrap();
        assert_eq!(
            [run(&db, q1), run(&db, q2), run(&db, q3)],
            in_txn,
            "after COMMIT"
        );

        // 本事务的写入参与近邻集合: 插入一个最近的、把 39 的向量改成最远的、删掉 38
        // —— 最近 3 行由 {39, 38, 37} 变成 {100, 37, 36}
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO v VALUES (100, 9, '[1.0, 0.0]')")
            .unwrap();
        db.execute("UPDATE v SET emb = '[0.0, 1.0]' WHERE id = 39")
            .unwrap();
        db.execute("DELETE FROM v WHERE id = 38").unwrap();
        let nearest = [
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3) ORDER BY id",
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3)",
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3) LIMIT 2",
            "SELECT id, g FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3) AND g = 9 ORDER BY id",
            "SELECT COUNT(*), SUM(id) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3)",
            "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 5) ORDER BY id LIMIT 2 OFFSET 1",
        ];
        let want = [
            s(&[36, 37, 100]),
            s(&[100, 37, 36]),
            s(&[100, 37]),
            vec!["Integer(100), Integer(9)".to_string()],
            vec!["Integer(3), Integer(173)".to_string()],
            s(&[35, 36]),
        ];
        let in_txn: Vec<Vec<String>> = nearest.iter().map(|q| run(&db, q)).collect();
        assert_eq!(
            in_txn,
            want.to_vec(),
            "in-txn: writes take part in the neighbour set"
        );
        db.execute("COMMIT").unwrap();
        let after: Vec<Vec<String>> = nearest.iter().map(|q| run(&db, q)).collect();
        assert_eq!(after, in_txn.to_vec(), "after COMMIT");
    }
}
