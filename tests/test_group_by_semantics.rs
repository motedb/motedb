//! 🔴 GROUP BY 的两处错值，分别在两种执行器模式下出现。本文件在两种模式下
//! 都必须通过 —— 期望值与执行器无关。
//!
//! * **日期 / 时间戳作分组键时以裸整数返回**（默认模式，向量化分组路径）:
//!   `SELECT d, COUNT(*) FROM t GROUP BY d` 的第一列是 `Integer(20454)` 而
//!   不是 `Date`。分组键在组表里按存储形式（天数 / 微秒）存放，输出时没有
//!   按键列的类型还原; 单表分组与 JOIN 分组两条路径都有。按日期分组是日志、
//!   事件类数据里最常见的分析形状
//! * **分组里对 BOOLEAN / DATE / TIMESTAMP 列求 SUM / AVG 恒为 0**
//!   （`MOTE_VEC=off`，通用分组路径）: 那里的累加器只认 Integer / Float

use motedb::types::{Date, Timestamp, Value};
use motedb::Database;
use std::collections::BTreeMap;
use tempfile::TempDir;

/// 1970-01-01 起的天数（`Date` 的存储形式）。
fn days(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) as i64 + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// 第 i 行: 日期 2026-01-02 起 5 天一轮，时间戳是当天 (i % 6) 点整。
fn row(i: i64) -> (i64, bool, Date, Timestamp) {
    let day = days(2026, 1, 2 + (i % 5) as u32);
    (
        i % 3,
        i % 2 == 0,
        Date::from_days(day as i32),
        Timestamp::from_micros(day * 86_400_000_000 + (i % 6) * 3_600_000_000),
    )
}

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, k INT, b BOOL, d DATE, ts TIMESTAMP)")
        .unwrap();
    db.execute("CREATE TABLE g (gid INT PRIMARY KEY, d DATE, label TEXT)")
        .unwrap();
    let mut values = Vec::new();
    for i in 0..12 {
        values.push(format!(
            "({i}, {}, {}, '2026-01-0{}', '2026-01-0{} 0{}:00:00')",
            i % 3,
            if i % 2 == 0 { "TRUE" } else { "FALSE" },
            2 + i % 5,
            2 + i % 5,
            i % 6
        ));
    }
    db.execute(&format!("INSERT INTO t VALUES {}", values.join(", ")))
        .unwrap();
    // 维度表（比事实表小 → JOIN 的 build 侧）
    for k in 0..3 {
        db.execute(&format!(
            "INSERT INTO g VALUES ({k}, '2026-02-0{}', 'g{k}')",
            k + 1
        ))
        .unwrap();
    }
    (dir, db)
}

fn q(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn canon_rows(rows: &[Vec<Value>]) -> Vec<String> {
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| format!("{v:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        })
        .collect()
}

/// 日期 / 时间戳分组键必须以 Date / Timestamp 返回 —— 单表分组的每条向量化
/// 子路径（整数键快路径、单键 Value 路径、多键路径）以及 JOIN 分组的两侧。
#[test]
fn calendar_group_keys_keep_their_type() {
    let (_dir, db) = setup();
    // (SQL, 结果里哪些列是日期键、哪些列是时间戳键)
    let shapes: &[(&str, &[usize], &[usize])] = &[
        // 整数键快路径（聚合列都是整数类）
        ("SELECT d, COUNT(*) FROM t GROUP BY d", &[0], &[]),
        ("SELECT ts, COUNT(*) FROM t GROUP BY ts", &[], &[0]),
        // 单键 Value 路径（聚合列是 BOOLEAN）
        ("SELECT d, SUM(b) FROM t GROUP BY d", &[0], &[]),
        (
            "SELECT ts, SUM(b), MIN(b), MAX(b) FROM t GROUP BY ts",
            &[],
            &[0],
        ),
        // 多键路径
        ("SELECT d, k, COUNT(*) FROM t GROUP BY d, k", &[0], &[]),
        (
            "SELECT k, d, ts, COUNT(*) FROM t GROUP BY k, d, ts",
            &[1],
            &[2],
        ),
        // 带 WHERE / ORDER BY / LIMIT
        (
            "SELECT d, COUNT(*) FROM t WHERE b = TRUE GROUP BY d ORDER BY d",
            &[0],
            &[],
        ),
        (
            "SELECT d, SUM(b) FROM t GROUP BY d ORDER BY d LIMIT 2",
            &[0],
            &[],
        ),
        (
            "SELECT ts, MAX(k) FROM t GROUP BY ts ORDER BY ts LIMIT 3",
            &[],
            &[0],
        ),
        // JOIN 分组: 探测侧日期键、build 侧日期键
        (
            "SELECT t.d, COUNT(*) FROM t JOIN g ON t.k = g.gid GROUP BY t.d",
            &[0],
            &[],
        ),
        (
            "SELECT g.d, COUNT(*), SUM(t.k) FROM t JOIN g ON t.k = g.gid GROUP BY g.d",
            &[0],
            &[],
        ),
    ];
    for &(sql, date_cols, ts_cols) in shapes {
        let rows = q(&db, sql);
        assert!(!rows.is_empty(), "{sql}: no rows");
        for r in &rows {
            for &c in date_cols {
                assert!(
                    matches!(r[c], Value::Date(_)),
                    "{sql}: group key column {c} lost its type: {:?}",
                    r[c]
                );
            }
            for &c in ts_cols {
                assert!(
                    matches!(r[c], Value::Timestamp(_)),
                    "{sql}: group key column {c} lost its type: {:?}",
                    r[c]
                );
            }
        }
    }
    // 锚点: 2026-01-02 那组有 3 行（id 0、5、10）。
    assert_eq!(
        canon_rows(&q(
            &db,
            "SELECT d, COUNT(*) FROM t GROUP BY d ORDER BY d LIMIT 1"
        )),
        vec![format!(
            "Date(Date {{ days: {} }}), Integer(3)",
            days(2026, 1, 2)
        )]
    );
}

/// 分组里对 BOOLEAN / DATE / TIMESTAMP 列的 SUM / AVG: 布尔按 0/1，日期按
/// 天数，时间戳按微秒（与不分组的聚合、与默认模式一致）。oracle 是 Rust
/// 侧按同样分组规则算出的值。
#[test]
fn grouped_sums_over_non_numeric_columns() {
    let (_dir, db) = setup();

    let mut per_k: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for i in 0..12 {
        per_k.entry(i % 3).or_default().push(i);
    }
    let expect: Vec<String> = per_k
        .iter()
        .map(|(k, ids)| {
            let n = ids.len() as f64;
            let t = ids.iter().filter(|&&i| row(i).1).count();
            let days_: i64 = ids.iter().map(|&i| row(i).2.days() as i64).sum();
            let micros: i64 = ids.iter().map(|&i| row(i).3.as_micros()).sum();
            format!(
                "Integer({k}), Integer({t}), Float({:?}), Integer({days_}), Float({:?}), Integer({micros})",
                t as f64 / n,
                days_ as f64 / n
            )
        })
        .collect();
    assert_eq!(
        canon_rows(&q(
            &db,
            "SELECT k, SUM(b), AVG(b), SUM(d), AVG(d), SUM(ts) FROM t GROUP BY k ORDER BY k"
        )),
        expect,
        "grouped sums by k"
    );

    // 按日期分组、带 WHERE b = TRUE（谓词是布尔列对布尔字面量）。
    let mut per_day: BTreeMap<i32, usize> = BTreeMap::new();
    for i in 0..12 {
        if row(i).1 {
            *per_day.entry(row(i).2.days()).or_default() += 1;
        }
    }
    let expect: Vec<String> = per_day
        .iter()
        .map(|(d, n)| format!("Date(Date {{ days: {d} }}), Integer({n}), Integer({n})"))
        .collect();
    assert_eq!(
        canon_rows(&q(
            &db,
            "SELECT d, SUM(b), COUNT(*) FROM t WHERE b = TRUE GROUP BY d ORDER BY d"
        )),
        expect,
        "grouped SUM(b) by d"
    );
}

/// JOIN 分组的输出列名不带表前缀 —— 与普通 JOIN 投影、向量化 JOIN 分组
/// 路径一致（此前关闭模式下是 `g.label`）。`ORDER BY g.label` 仍按 SELECT
/// 列表里书写的名字解析，结果必须真的排好序。
#[test]
fn join_group_columns_are_named_without_the_qualifier() {
    let (_dir, db) = setup();
    // (SQL, 期望的各组行数，按输出顺序)
    let shapes = [
        (
            "SELECT g.label, COUNT(*) FROM t JOIN g ON t.k = g.gid \
             GROUP BY g.label ORDER BY g.label",
            vec![4, 4, 4],
        ),
        (
            "SELECT g.label, COUNT(*) FROM t JOIN g ON t.k = g.gid \
             GROUP BY g.label ORDER BY COUNT(*) DESC, g.label",
            vec![4, 4, 4],
        ),
        // b = TRUE 只剩 6 行（id 为偶数的）
        (
            "SELECT g.label, SUM(b) FROM t JOIN g ON t.k = g.gid WHERE b = TRUE \
             GROUP BY g.label ORDER BY g.label",
            vec![2, 2, 2],
        ),
    ];
    for (sql, want) in shapes {
        let r = db
            .execute(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .materialize()
            .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
        let (cols, rows) = r
            .select_rows()
            .unwrap_or_else(|| panic!("{sql}: not a row result"));
        assert_eq!(cols.len(), 2, "{sql}");
        assert_eq!(cols[0], "label", "{sql}: first output column name");
        let labels: Vec<&str> = rows
            .iter()
            .map(|r| match &r[0] {
                Value::Text(t) => t.as_str(),
                other => panic!("{sql}: {other:?}"),
            })
            .collect();
        assert_eq!(labels, vec!["g0", "g1", "g2"], "{sql}");
        let counts: Vec<i64> = rows
            .iter()
            .map(|r| match &r[1] {
                Value::Integer(i) => *i,
                other => panic!("{sql}: {other:?}"),
            })
            .collect();
        assert_eq!(counts, want, "{sql}");
    }
}
