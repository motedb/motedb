//! 空表上先跑一次按向量距离排序的查询，再往表里写数据: 之后读回来整行 NULL、
//! `UPDATE` 报 "Column 'id' cannot be null"，CHECKPOINT 之后重开库还是 NULL。**默认
//! 配置下即可复现**，向量化执行器开 / 关都一样，已发布的 0.18.6 上同样复现（有没有
//! 向量索引都一样）。
//!
//! `SELECT … ORDER BY emb <-> '[1, 0]' LIMIT k` 在表上还没有列存时（刚建好的空表）
//! 用**空的列类型**把列存建了出来; 之后的 INSERT 都落进这个没有列的存储 —— 写缓冲
//! 按存储的列逐列追加，各列的值当场丢掉，只剩行号。没有索引的 `KNN_SEARCH` 走全表
//! 精确近邻，同样会建。
//!
//! 现在没有给列类型的调用方按表在注册表里的 schema 建列存，之后的读写与没跑过那条
//! 查询的表完全一样。

use motedb::Database;
use tempfile::TempDir;

fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    (
        cols.iter().map(|s| s.as_str().to_string()).collect(),
        rows.iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        motedb::types::Value::Integer(i) => i.to_string(),
                        motedb::types::Value::Float(f) => format!("{f:.4}"),
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect(),
    )
}

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

/// 写入之后逐个检查: 整表扫描、按主键取行、按距离排序、按距离过滤。
fn check(db: &Database, phase: &str, all: &[[&str; 2]], within: &[&str], d0: &str) {
    let t = |sql: &str| format!("[{phase}] {sql}");
    let sql = "SELECT id, emb <-> '[1, 0]' AS d FROM t ORDER BY id";
    let got = run(db, sql);
    assert_eq!(got.0, s(&["id", "d"]), "{}: 列名", t(sql));
    let want: Vec<Vec<String>> = all
        .iter()
        .map(|r| vec![r[0].to_string(), r[1].to_string()])
        .collect();
    assert_eq!(got.1, want, "{}", t(sql));
    // 按到 [1, 0] 的距离升序的 id
    let mut ordered: Vec<&[&str; 2]> = all.iter().collect();
    ordered.sort_by(|a, b| {
        a[1].parse::<f64>()
            .unwrap()
            .partial_cmp(&b[1].parse::<f64>().unwrap())
            .unwrap()
    });
    let ids = |n: usize, m: usize| -> Vec<Vec<String>> {
        ordered
            .iter()
            .skip(m)
            .take(n)
            .map(|r| vec![r[0].to_string()])
            .collect()
    };
    let sql = "SELECT id FROM t ORDER BY emb <-> '[1, 0]' LIMIT 2";
    assert_eq!(run(db, sql).1, ids(2, 0), "{}", t(sql));
    // LIMIT 是跳过 OFFSET 行之后最多取的行数
    let sql = "SELECT id FROM t ORDER BY emb <-> '[1, 0]' LIMIT 2 OFFSET 1";
    assert_eq!(run(db, sql).1, ids(2, 1), "{}", t(sql));
    let sql = "SELECT id FROM t ORDER BY emb <-> '[1, 0]' LIMIT 1 OFFSET 2";
    assert_eq!(run(db, sql).1, ids(1, 2), "{}", t(sql));
    let sql = "SELECT id FROM t WHERE emb <-> '[1, 0]' < 0.3 ORDER BY id";
    let want: Vec<Vec<String>> = within.iter().map(|i| vec![i.to_string()]).collect();
    assert_eq!(run(db, sql).1, want, "{}", t(sql));
    let sql = "SELECT id, emb <-> '[1, 0]' AS d FROM t WHERE id = 0";
    assert_eq!(
        run(db, sql).1,
        vec![vec!["0".to_string(), d0.to_string()]],
        "{}: 按主键取行",
        t(sql)
    );
    let sql = "SELECT id FROM t WHERE id >= 2 ORDER BY id";
    let want: Vec<Vec<String>> = all
        .iter()
        .filter(|r| r[0] >= "2")
        .map(|r| vec![r[0].to_string()])
        .collect();
    assert_eq!(run(db, sql).1, want, "{}", t(sql));
    let sql = "SELECT COUNT(*) FROM t";
    assert_eq!(
        run(db, sql).1,
        vec![vec![all.len().to_string()]],
        "{}",
        t(sql)
    );
}

fn scenario(name: &str, indexed: bool, empty_queries: &[&str]) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, emb VECTOR(2))")
        .unwrap();
    if indexed {
        db.execute("CREATE VECTOR INDEX ti ON t(emb)").unwrap();
    }
    for q in empty_queries {
        let (cols, rows) = run(&db, q);
        assert!(
            rows.is_empty(),
            "[{name}] 空表上的 {q} 应当 0 行，得到 {rows:?}"
        );
        assert!(
            cols == s(&["id"]) || cols == s(&["id", "d"]),
            "[{name}] 空表上的 {q} 列名: {cols:?}"
        );
    }
    db.execute("INSERT INTO t VALUES (0, '[0.1, 0.9]'), (1, '[0.9, 0.1]'), (2, '[0.5, 0.5]'), (3, '[0.8, 0.2]')")
        .unwrap();
    // 到 [1, 0] 的距离: 0 → 1.2728、1 → 0.1414、2 → 0.7071、3 → 0.2828
    let all = [
        ["0", "1.2728"],
        ["1", "0.1414"],
        ["2", "0.7071"],
        ["3", "0.2828"],
    ];
    check(&db, &format!("{name} 写缓冲"), &all, &["1", "3"], "1.2728");

    // 0 改到查询点旁边（距离 0.0707），1 删掉
    db.execute("UPDATE t SET emb = '[0.95, 0.05]' WHERE id = 0")
        .unwrap();
    assert_eq!(
        run(&db, "SELECT id FROM t ORDER BY id").1,
        vec![s(&["0"]), s(&["1"]), s(&["2"]), s(&["3"])],
        "[{name}] UPDATE 之后"
    );
    db.execute("DELETE FROM t WHERE id = 1").unwrap();
    let after = [["0", "0.0707"], ["2", "0.7071"], ["3", "0.2828"]];
    check(
        &db,
        &format!("{name} 写缓冲，改 0 删 1"),
        &after,
        &["0", "3"],
        "0.0707",
    );

    db.execute("CHECKPOINT").unwrap();
    check(
        &db,
        &format!("{name} CHECKPOINT"),
        &after,
        &["0", "3"],
        "0.0707",
    );

    drop(db);
    let db = Database::open(dir.path()).unwrap();
    check(&db, &format!("{name} 重开"), &after, &["0", "3"], "0.0707");

    // 事务里照常读写
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO t VALUES (4, '[0.99, 0.01]')")
        .unwrap();
    db.execute("UPDATE t SET emb = '[0.1, 0.9]' WHERE id = 3")
        .unwrap();
    let in_txn = [
        ["0", "0.0707"],
        ["2", "0.7071"],
        ["3", "1.2728"],
        ["4", "0.0141"],
    ];
    check(
        &db,
        &format!("{name} 事务里"),
        &in_txn,
        &["0", "4"],
        "0.0707",
    );
    db.execute("COMMIT").unwrap();
    check(
        &db,
        &format!("{name} COMMIT 之后"),
        &in_txn,
        &["0", "4"],
        "0.0707",
    );
}

const ORDER: &str = "SELECT id FROM t ORDER BY emb <-> '[1, 0]' LIMIT 2";
const ORDER_OFFSET: &str = "SELECT id, emb <-> '[1, 0]' AS d FROM t ORDER BY d LIMIT 2 OFFSET 1";
const KNN: &str = "SELECT id FROM t WHERE KNN_SEARCH(emb, '[1, 0]', 2)";

#[test]
fn vector_order_by_on_empty_table_keeps_later_writes_readable() {
    scenario("没有索引", false, &[ORDER]);
    scenario("有向量索引", true, &[ORDER]);
}

#[test]
fn other_distance_queries_on_empty_table_keep_later_writes_readable() {
    scenario("带 OFFSET 与别名", false, &[ORDER_OFFSET, ORDER]);
    scenario("没有索引的 KNN_SEARCH", false, &[KNN]);
    scenario(
        "全部",
        true,
        &[ORDER, ORDER_OFFSET, KNN, "SELECT id FROM t"],
    );
}
