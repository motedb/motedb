//! `LATEST BY` 在时间戳列带 NULL 的表上。
//!
//! 只要表里有一个 NULL 时间戳，所有 `LATEST BY` 查询都报错 —— "Timestamp column
//! 't.ts' must be TIMESTAMP or INTEGER type"，哪怕时间戳列根本没被选出来、NULL 所在
//! 的行也被 WHERE 滤掉了。**默认配置下即可复现**，向量化执行器开 / 关都一样，已
//! 发布的 0.18.5 上同样复现。传感器偶发缺时间戳、事件回填一半的表很常见。
//!
//! 现在: 时间戳为 NULL 的行不会成为"最新"—— 组里有时间戳非空的行时取其中最新的
//! （并列保留先出现的）; 全为空时退回行号，取最后一行（同没有 TIMESTAMP 列的表）。
//! 每组仍然恰好一行。事务里同样看到未提交的写入。
//!
//! 期望值由测试里的 Rust 代码从原始行算出; 写缓冲 / CHECKPOINT 之后 / 多段且有
//! UPDATE、DELETE 三种布局都要一致。

use motedb::types::{Timestamp, Value};
use motedb::Database;
use tempfile::TempDir;

#[derive(Clone, Debug)]
struct Rec {
    id: i64,
    host: &'static str,
    /// 微秒; `None` = NULL
    ts: Option<i64>,
    v: i64,
}

fn micros(day: u32, hour: u32) -> i64 {
    // 2024-01-<day> <hour>:00:00
    let days = 19_723 + day as i64 - 1; // 2024-01-01 = 19723
    days * 86_400_000_000 + hour as i64 * 3_600_000_000
}

fn base_rows() -> Vec<Rec> {
    vec![
        Rec {
            id: 1,
            host: "a",
            ts: Some(micros(1, 0)),
            v: 1,
        },
        Rec {
            id: 2,
            host: "a",
            ts: Some(micros(3, 0)),
            v: 2,
        },
        // a 组里最新的行没有时间戳: 不能让它顶掉 id=2
        Rec {
            id: 3,
            host: "a",
            ts: None,
            v: 3,
        },
        // b 组全是没有时间戳的行: 取最后一行
        Rec {
            id: 4,
            host: "b",
            ts: None,
            v: 4,
        },
        Rec {
            id: 5,
            host: "b",
            ts: None,
            v: 5,
        },
        // c 组: 时间戳并列，保留先出现的
        Rec {
            id: 6,
            host: "c",
            ts: Some(micros(2, 0)),
            v: 6,
        },
        Rec {
            id: 7,
            host: "c",
            ts: Some(micros(2, 0)),
            v: 7,
        },
        Rec {
            id: 8,
            host: "c",
            ts: None,
            v: 8,
        },
        Rec {
            id: 9,
            host: "c",
            ts: Some(micros(2, 0)),
            v: 9,
        },
        // 倒序写入的组: 最新的时间戳不在最后一行
        Rec {
            id: 10,
            host: "d",
            ts: Some(micros(9, 0)),
            v: 10,
        },
        Rec {
            id: 11,
            host: "d",
            ts: Some(micros(5, 0)),
            v: 11,
        },
    ]
}

fn setup() -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, host TEXT, ts TIMESTAMP, v INT)")
        .unwrap();
    let mut chunk = String::new();
    for r in base_rows() {
        let ts =
            r.ts.map(|m| format!("'{}'", Timestamp::from_micros(m).to_iso()))
                .unwrap_or_else(|| "NULL".into());
        if !chunk.is_empty() {
            chunk.push_str(", ");
        }
        chunk.push_str(&format!("({}, '{}', {}, {})", r.id, r.host, ts, r.v));
    }
    db.execute(&format!("INSERT INTO t VALUES {chunk}"))
        .unwrap();
    (db, dir)
}

fn ts_value(m: i64) -> Value {
    Value::Timestamp(Timestamp::from_micros(m))
}

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Text(t) => t.to_string(),
        Value::Timestamp(t) => t.to_iso(),
        other => format!("{other:?}"),
    }
}

fn rows_of(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let (cols, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    (cols.to_vec(), rows.to_vec())
}

/// `LATEST BY host` 在 `rows` 上的结果（按 host 升序）
fn latest(rows: &[Rec]) -> Vec<Rec> {
    let mut hosts: Vec<&'static str> = rows.iter().map(|r| r.host).collect();
    hosts.sort();
    hosts.dedup();
    hosts
        .into_iter()
        .map(|h| {
            let mut best: Option<&Rec> = None;
            // 行按行号升序出现
            for r in rows.iter().filter(|r| r.host == h) {
                let take = match (best, r.ts) {
                    (None, _) => true,
                    (Some(b), Some(ts)) => match b.ts {
                        Some(max) => ts > max,
                        None => true,
                    },
                    (Some(b), None) => b.ts.is_none() && r.id > b.id,
                };
                if take {
                    best = Some(r);
                }
            }
            best.expect("non-empty group").clone()
        })
        .collect()
}

fn check(db: &Database, model: &[Rec], phase: &str) {
    let want = latest(model);
    let sorted = |mut rows: Vec<Vec<Value>>| -> Vec<String> {
        rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        rows.iter()
            .map(|r| r.iter().map(cell).collect::<Vec<_>>().join("|"))
            .collect()
    };
    let rec_row = |r: &Rec| -> Vec<Value> {
        vec![
            Value::Integer(r.id),
            Value::text(r.host.to_string()),
            r.ts.map(ts_value).unwrap_or(Value::Null),
            Value::Integer(r.v),
        ]
    };
    let want_rows: Vec<Vec<Value>> = want.iter().map(rec_row).collect();

    // 不带 ORDER BY: 行集合相同
    let (cols, got) = rows_of(db, "SELECT id, host, ts, v FROM t LATEST BY host");
    assert_eq!(cols, vec!["id", "host", "ts", "v"], "{phase}");
    assert_eq!(
        sorted(got),
        sorted(want_rows.clone()),
        "[{phase}] LATEST BY host"
    );

    // ORDER BY host: 逐行相同
    let (_, got) = rows_of(
        db,
        "SELECT id, host, ts, v FROM t LATEST BY host ORDER BY host",
    );
    assert_eq!(got, want_rows, "[{phase}] LATEST BY host ORDER BY host");

    // 时间戳列不在 SELECT 里
    let (_, got) = rows_of(db, "SELECT host, v FROM t LATEST BY host ORDER BY host");
    let want2: Vec<Vec<Value>> = want
        .iter()
        .map(|r| vec![Value::text(r.host.to_string()), Value::Integer(r.v)])
        .collect();
    assert_eq!(got, want2, "[{phase}] host, v LATEST BY host");

    // WHERE 先于 LATEST BY
    let filtered: Vec<Rec> = model
        .iter()
        .filter(|r| r.v != 2 && r.id != 10)
        .cloned()
        .collect();
    let (_, got) = rows_of(
        db,
        "SELECT id, host, ts, v FROM t WHERE v <> 2 AND id <> 10 LATEST BY host ORDER BY host",
    );
    let want3: Vec<Vec<Value>> = latest(&filtered).iter().map(rec_row).collect();
    assert_eq!(got, want3, "[{phase}] WHERE … LATEST BY host");

    // 派生表 / 聚合
    let (_, got) = rows_of(
        db,
        "SELECT COUNT(*), SUM(v) FROM (SELECT id, host, v FROM t LATEST BY host) x",
    );
    let sum: i64 = want.iter().map(|r| r.v).sum();
    assert_eq!(
        got,
        vec![vec![Value::Integer(want.len() as i64), Value::Integer(sum)]],
        "[{phase}] LATEST BY in a derived table"
    );

    // 分组键带表前缀
    let (_, got) = rows_of(db, "SELECT id FROM t LATEST BY t.host ORDER BY host");
    assert_eq!(
        got,
        want.iter()
            .map(|r| vec![Value::Integer(r.id)])
            .collect::<Vec<_>>(),
        "[{phase}] LATEST BY t.host"
    );
}

#[test]
fn latest_by_with_null_timestamps_all_layouts() {
    let (db, _dir) = setup();
    let mut model = base_rows();
    check(&db, &model, "buffer");

    db.execute("CHECKPOINT").unwrap();
    check(&db, &model, "checkpoint");

    // 多段: a 组补上一个更晚的时间戳、c 组最新的两行被删、新组 e
    db.execute("UPDATE t SET ts = '2024-02-01 00:00:00' WHERE id = 3")
        .unwrap();
    db.execute("DELETE FROM t WHERE id = 6 OR id = 9").unwrap();
    db.execute("INSERT INTO t VALUES (12, 'e', NULL, 12), (13, 'e', '2024-01-20 00:00:00', 13)")
        .unwrap();
    model[2].ts = Some(micros(32, 0));
    model.retain(|r| r.id != 6 && r.id != 9);
    model.push(Rec {
        id: 12,
        host: "e",
        ts: None,
        v: 12,
    });
    model.push(Rec {
        id: 13,
        host: "e",
        ts: Some(micros(20, 0)),
        v: 13,
    });
    check(&db, &model, "multi-segment");
}

/// 事务里: LATEST BY 看到未提交的写入，与 COMMIT 之后一致; ROLLBACK 之后回到从前
#[test]
fn latest_by_in_a_transaction() {
    let (db, _dir) = setup();
    db.execute("CHECKPOINT").unwrap();
    let q = "SELECT id, host, ts, v FROM t LATEST BY host ORDER BY host";
    let before = rows_of(&db, q).1;
    assert_eq!(
        before.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
        vec![
            Value::Integer(2),
            Value::Integer(5),
            Value::Integer(6),
            Value::Integer(10)
        ]
    );

    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO t VALUES (20, 'a', NULL, 20)")
        .unwrap();
    db.execute("UPDATE t SET ts = '2024-03-01 00:00:00' WHERE id = 4")
        .unwrap();
    db.execute("DELETE FROM t WHERE id = 10").unwrap();
    let in_txn = rows_of(&db, q).1;
    assert_eq!(
        in_txn.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
        // a: NULL 时间戳的新行不顶掉 id=2; b: id=4 有了最晚的时间戳; d: 最新的被删，退到 id=11
        vec![
            Value::Integer(2),
            Value::Integer(4),
            Value::Integer(6),
            Value::Integer(11)
        ],
        "in-txn"
    );
    db.execute("COMMIT").unwrap();
    assert_eq!(rows_of(&db, q).1, in_txn, "after COMMIT");

    db.execute("BEGIN").unwrap();
    db.execute("UPDATE t SET ts = '2025-01-01 00:00:00' WHERE id = 5")
        .unwrap();
    let changed = rows_of(&db, q).1;
    assert_eq!(changed[1][0], Value::Integer(5), "in-txn update is visible");
    db.execute("ROLLBACK").unwrap();
    assert_eq!(rows_of(&db, q).1, in_txn, "after ROLLBACK");
}
