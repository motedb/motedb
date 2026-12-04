//! 🔴 带 LIMIT 的表达式谓词查询: 分页必须与"全量结果再切片"逐行相同。
//!
//! 表达式谓词（`WHERE id % 2 = 0`、`WHERE a + b > 10`、含子查询的 WHERE …）
//! 走不了"列 对 字面量"的快路径，此前一律落到通用扫描: 先把全部满足条件的
//! 行物化出来、再排序、再截断 —— `LIMIT 10` 要付全表扫描的代价（30 万行上
//! 约 64ms）。现在:
//! * 没有 ORDER BY / DISTINCT / 分组 / 聚合时，OFFSET/LIMIT 下推给扫描;
//! * 扫描按 key 序惰性进行: 刚进入一个段用点读取，访问超过 64 行还没凑够才
//!   切到整列缓存解码（`store.scan()` 的 MergeCursor 是给合并 / 压缩用的，
//!   每次创建都会整列解码全部列、排序全部行号）。
//!
//! oracle: 同一条查询不带 LIMIT/OFFSET 的结果（走原来的 MergeCursor 路径）
//! 再切片 —— 两套实现互为对照。行序约定是 key 序（升序），所以切片比较是
//! 逐行精确的。

use motedb::Database;
use tempfile::TempDir;

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| r.iter().map(|v| format!("{v:?}")).collect())
        .collect()
}

/// 六段，id 按批次取模分配（各段 key 区间交错）; 之后 UPDATE / DELETE 产生
/// 跨段版本与墓碑。
fn build(dir: &std::path::Path) -> Database {
    let db = Database::create(dir).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, s TEXT)")
        .unwrap();
    let batches = 6;
    let per = 400;
    for k in 0..batches {
        let mut chunk = String::new();
        for id in (k..batches * per).step_by(batches) {
            if !chunk.is_empty() {
                chunk.push(',');
            }
            chunk.push_str(&format!(
                "({}, {}, {}, '{}')",
                id,
                id % 17,
                (id * 7) % 23,
                ["us", "eu", "ap"][id % 3]
            ));
        }
        db.execute(&format!("INSERT INTO t VALUES {chunk}"))
            .unwrap();
        let _ = db.query("SELECT id FROM t WHERE s = 'zzz'"); // flush → 段边界
    }
    db.execute("UPDATE t SET a = a + 1000, s = 'upd' WHERE id % 9 = 4")
        .unwrap();
    db.execute("DELETE FROM t WHERE id % 13 = 5").unwrap();
    // 再来一批留在写缓冲里（含一行 a 为 NULL）
    db.execute(
        "INSERT INTO t VALUES (9000, 5, 5, 'buf'), (9001, 6, 6, 'buf'), (9002, NULL, 2, 'buf')",
    )
    .unwrap();
    db
}

const PREDICATES: &[&str] = &[
    "id % 2 = 0",
    "a % 17 = 3",
    "a + b > 25",
    "a * 2 < b",
    "a > 10 AND b < 20",
    "a > 30 OR b > 18",
    "NOT (a < 5)",
    "s = 'eu' OR a > 1000",
    "a BETWEEN 5 AND 9",
    "s IN ('us', 'upd')",
    "s LIKE 'e%'",
    "s <> 'us' AND id % 3 = 1",
    "a IS NULL",
    "id % 97 = 0",         // 选择性强: 要访问很多行才凑够一页
    "a = 1004 AND b >= 0", // 几乎不命中（只有被 UPDATE 过的少数行）
    "a > (SELECT AVG(a) FROM t)",
    "b IN (SELECT b FROM t WHERE a > 1010)",
    "EXISTS (SELECT 1 FROM t AS x WHERE x.id = t.id + 1 AND x.a > 500)",
    "a % 3 = CASE WHEN b > 11 THEN 1 ELSE 2 END",
];

const PAGES: &[(usize, usize)] = &[(10, 0), (10, 5), (3, 37), (50, 1000), (1, 0)];

fn check_pages(db: &Database, reopen: bool) -> usize {
    let mut checked = 0usize;
    for pred in PREDICATES {
        for projection in ["id", "id, a, s", "a + b, id"] {
            let base = format!("SELECT {projection} FROM t WHERE {pred}");
            let full = rows(db, &base);
            assert!(
                !full.is_empty(),
                "{base}: predicate matches nothing (test data drifted)"
            );
            for &(limit, offset) in PAGES {
                let page = rows(db, &format!("{base} LIMIT {limit} OFFSET {offset}"));
                let want: Vec<_> = full.iter().skip(offset).take(limit).cloned().collect();
                assert_eq!(
                    page, want,
                    "{base} LIMIT {limit} OFFSET {offset} (after reopen = {reopen})"
                );
                checked += 1;
            }
        }
    }
    checked
}

#[test]
fn pages_equal_slices_of_the_full_result() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("m.mote");
    let expected = PREDICATES.len() * 3 * PAGES.len();
    {
        let db = build(&path);
        assert_eq!(check_pages(&db, false), expected);
    }
    {
        let db = Database::open(&path).unwrap();
        let _ = db.execute("CHECKPOINT");
        assert_eq!(check_pages(&db, true), expected);
    }
}

/// 谓词命中很少时（选择性强的表达式），分页同样正确 —— 这类查询会访问很多
/// 行，是"超过 64 行后切到整列缓存"的那条分支。
#[test]
fn selective_predicates_paging() {
    let dir = TempDir::new().unwrap();
    let db = build(dir.path());
    for pred in ["id % 97 = 0", "a = 1004 AND b >= 0", "id > 8000"] {
        let base = format!("SELECT id, a FROM t WHERE {pred}");
        let full = rows(&db, &base);
        let n = full.len();
        for &(limit, offset) in &[(3, 0), (2, n / 2), (5, n.saturating_sub(1))] {
            assert_eq!(
                rows(&db, &format!("{base} LIMIT {limit} OFFSET {offset}")),
                full.iter()
                    .skip(offset)
                    .take(limit)
                    .cloned()
                    .collect::<Vec<_>>(),
                "{base} LIMIT {limit} OFFSET {offset}"
            );
        }
        // OFFSET 超过结果集 → 空
        assert!(rows(&db, &format!("{base} LIMIT 5 OFFSET {}", n + 10)).is_empty());
    }
}

/// 不能下推的形状（排序 / 去重 / 聚合 / 窗口）结果不受影响: 分页作用于
/// 排序、去重之后。
#[test]
fn shapes_that_cannot_push_limit_down() {
    let dir = TempDir::new().unwrap();
    let db = build(dir.path());
    let sorted = rows(
        &db,
        "SELECT id FROM t WHERE id % 2 = 0 ORDER BY a DESC, id LIMIT 5 OFFSET 10",
    );
    let full_sorted = rows(&db, "SELECT id FROM t WHERE id % 2 = 0 ORDER BY a DESC, id");
    assert_eq!(sorted, full_sorted[10..15].to_vec());

    let distinct = rows(
        &db,
        "SELECT DISTINCT a FROM t WHERE id % 2 = 0 LIMIT 4 OFFSET 7",
    );
    let full_distinct = rows(&db, "SELECT DISTINCT a FROM t WHERE id % 2 = 0");
    assert_eq!(distinct, full_distinct[7..11].to_vec());

    let agg = rows(
        &db,
        "SELECT COUNT(*) FROM t WHERE id % 2 = 0 LIMIT 1 OFFSET 1",
    );
    assert!(agg.is_empty(), "OFFSET past the single aggregate row");
    assert_eq!(
        rows(&db, "SELECT MAX(a) FROM t WHERE id % 2 = 0 LIMIT 1"),
        vec![vec![format!(
            "Integer({})",
            (0..2400)
                .filter(|i| i % 13 != 5 && i % 2 == 0)
                .map(|i| if i % 9 == 4 { i % 17 + 1000 } else { i % 17 })
                .max()
                .unwrap()
        )]]
    );
}
