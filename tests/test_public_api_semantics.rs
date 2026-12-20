//! 公开 API 的语义回归（0.18.7 一轮"已知项"的收口）。每一条都先在 0.18.6 上失败:
//!
//! - `query_timestamp_range` 跨纪元（含 `i64::MIN..=i64::MAX`）的范围返回 0 行
//! - `scan_table_rows_batched` 对列存（ColSegmentStore）的表返回 0 行
//! - `for_each` 的 `has_more` 在行数恰好等于 `max_rows` 时误报 true
//! - 时间索引丢了之后 `checkpoint_full` 重建时读不到多段的列存表
//!
//! 0.18.8 加的一条（在 0.18.7 上编译不过 —— 那里没有这个方法）:
//!
//! - `Database` 包装上没法给全文索引选分词器: `create_text_index_with_tokenizer` 只在引擎
//!   `MoteDB` 上, 而它上面没有 SQL

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::{Timestamp, Value};
use motedb::Database;
use std::collections::BTreeSet;
use std::sync::Arc;

/// 底层引擎上执行一条语句（`scan_table_rows_batched` 只在 `MoteDB` 上, 不在 `Database`
/// 包装上）
fn exec(db: &Arc<motedb::MoteDB>, text: &str) {
    let stmt = Parser::new(Lexer::new(text).tokenize().unwrap())
        .parse()
        .unwrap();
    QueryExecutor::new(Arc::clone(db))
        .execute_streaming_ref(&stmt)
        .unwrap()
        .materialize()
        .unwrap();
}

fn sql(db: &Database, text: &str) -> usize {
    rows_of(db, text).len()
}

/// 一条语句物化之后的全部行
fn rows_of(db: &Database, text: &str) -> Vec<Vec<Value>> {
    match db
        .execute_prepared(text, vec![])
        .unwrap()
        .materialize()
        .unwrap()
    {
        motedb::QueryResult::Select { rows, .. } => rows,
        _ => Vec::new(),
    }
}

fn ids(db: &Database, start: i64, end: i64) -> BTreeSet<i64> {
    db.query_timestamp_range(start, end)
        .unwrap()
        .into_iter()
        .map(|r| r as i64)
        .collect()
}

/// 时间索引按微秒的无符号位模式排序: 负数（1970 年之前）排在所有正数之后。一个横跨
/// 纪元的范围在无符号空间里断成两截, 直接 cast 成 u64 之后起点大于终点, 查到 0 行。
#[test]
fn timestamp_range_across_epoch_returns_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let db = Database::create(tmp.path().join("ts.mote")).unwrap();
    sql(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP, v INT)",
    );
    // 纪元前后各几个, 外加两个离得远的
    let stamps: [i64; 8] = [
        -9_000_000_000,
        -2_000_000,
        -1_000_000,
        -1,
        0,
        1,
        1_000_000,
        9_000_000_000,
    ];
    let mut inserted = Vec::new();
    for (i, m) in stamps.iter().enumerate() {
        let rid = db
            .insert_row(
                "t",
                vec![
                    Value::Integer(i as i64),
                    Value::Timestamp(Timestamp::from_micros(*m)),
                    Value::Integer(i as i64 * 10),
                ],
            )
            .unwrap();
        inserted.push((rid as i64, *m));
    }
    let want = |lo: i64, hi: i64| -> BTreeSet<i64> {
        inserted
            .iter()
            .filter(|(_, m)| *m >= lo && *m <= hi)
            .map(|(rid, _)| *rid)
            .collect()
    };

    // 整个 i64 范围: 之前 start as u64 = 2^63 > end as u64 = 2^63-1, 0 行
    assert_eq!(ids(&db, i64::MIN, i64::MAX), want(i64::MIN, i64::MAX));
    // 横跨纪元
    assert_eq!(ids(&db, -1_500_000, 1_500_000), want(-1_500_000, 1_500_000));
    assert_eq!(
        ids(&db, -9_000_000_000, 9_000_000_000),
        want(-9_000_000_000, 9_000_000_000)
    );
    // 只在一侧的范围照旧
    assert_eq!(
        ids(&db, -2_500_000, -1_000_000),
        want(-2_500_000, -1_000_000)
    );
    assert_eq!(ids(&db, 0, 2_000_000), want(0, 2_000_000));
    assert_eq!(ids(&db, 5, 9), BTreeSet::new());
    db.checkpoint().unwrap();
    // 落盘之后走的是持久化的索引, 同样的范围
    assert_eq!(ids(&db, i64::MIN, i64::MAX), want(i64::MIN, i64::MAX));
    assert_eq!(ids(&db, -1_500_000, 1_500_000), want(-1_500_000, 1_500_000));
}

/// 列存表的行不在 LSM 里; 批量扫描只查 LSM, 于是返回 0 个批次。
#[test]
fn batched_scan_reads_column_store_tables() {
    let tmp = tempfile::tempdir().unwrap();
    let db = Arc::new(motedb::MoteDB::create(tmp.path().join("batched.mote")).unwrap());
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, g INT)");
    let mut values = String::new();
    for i in 0..250i64 {
        if i > 0 {
            values.push(',');
        }
        values.push_str(&format!("({}, {})", i, i % 7));
    }
    exec(&db, &format!("INSERT INTO t VALUES {values}"));
    db.checkpoint().unwrap();

    let mut sizes: Vec<usize> = Vec::new();
    let mut rows: Vec<(i64, i64)> = Vec::new();
    let batches = db.scan_table_rows_batched("t", 100).unwrap();
    for batch in batches {
        let batch = batch.unwrap();
        sizes.push(batch.len());
        for (rid, row) in batch {
            rows.push((
                rid as i64,
                match row[1] {
                    Value::Integer(g) => g,
                    ref o => panic!("g = {o:?}"),
                },
            ));
        }
    }
    assert_eq!(sizes, vec![100, 100, 50], "batch sizes");
    let want: Vec<(i64, i64)> = (0..250).map(|i| (i, i % 7)).collect();
    assert_eq!(rows, want, "rows in key order");

    // 删掉一行、改一行之后: 批量扫描与流式扫描、与 SQL 看到同一批行
    exec(&db, "DELETE FROM t WHERE id = 7");
    exec(&db, "UPDATE t SET g = 99 WHERE id = 8");
    db.checkpoint().unwrap();
    let mut batched: Vec<(i64, i64)> = Vec::new();
    let it = db.scan_table_rows_batched("t", 37).unwrap();
    for batch in it {
        for (rid, row) in batch.unwrap() {
            batched.push((
                rid as i64,
                match row[1] {
                    Value::Integer(g) => g,
                    ref o => panic!("g = {o:?}"),
                },
            ));
        }
    }
    let mut streamed: Vec<(i64, i64)> = Vec::new();
    let it = db.scan_table_rows_streaming("t").unwrap();
    for item in it {
        let (rid, row) = item.unwrap();
        streamed.push((
            rid as i64,
            match row[1] {
                Value::Integer(g) => g,
                ref o => panic!("g = {o:?}"),
            },
        ));
    }
    assert_eq!(batched, streamed);
    assert_eq!(batched.len(), 249);
    assert!(batched.iter().all(|(rid, _)| *rid != 7));
    assert_eq!(
        batched.iter().find(|(rid, _)| *rid == 8).map(|(_, g)| *g),
        Some(99)
    );

    // 批大小为 0 时不死循环、照旧给出全部行
    let mut n = 0usize;
    let it = db.scan_table_rows_batched("t", 0).unwrap();
    for batch in it {
        n += batch.unwrap().len();
    }
    assert_eq!(n, 249);
}

/// `has_more` 的含义是"还有没交付的行"。恰好 max_rows 行时没有剩余, 此前各条流式路径
/// 都是"数到 max 就报还有"。
#[test]
fn for_each_has_more_is_exact() {
    let tmp = tempfile::tempdir().unwrap();
    let db = Database::create(tmp.path().join("fe.mote")).unwrap();
    sql(&db, "CREATE TABLE t (id INT PRIMARY KEY, g INT)");
    for i in 0..100i64 {
        db.execute(&format!("INSERT INTO t VALUES ({}, {})", i, i % 7))
            .unwrap();
    }
    let shapes = [
        "SELECT id FROM t",
        "SELECT id FROM t ORDER BY id",
        "SELECT id FROM t ORDER BY g DESC, id",
        "SELECT id FROM t ORDER BY id LIMIT 60",
        "SELECT id FROM t ORDER BY id LIMIT 50 OFFSET 10",
        "SELECT DISTINCT g FROM t",
        "SELECT DISTINCT g FROM t ORDER BY g",
        "SELECT g, COUNT(*) FROM t GROUP BY g",
        "SELECT id FROM t WHERE g = 3",
    ];
    let mut checked = 0;
    for q in shapes {
        let all = rows_of(&db, q);
        let total = all.len();
        assert!(total > 0, "{q}: empty result");
        for max in [
            0usize,
            1,
            total / 2,
            total.saturating_sub(1),
            total,
            total + 5,
        ] {
            // 交付的行必须就是这条语句结果集里的前 max 行（同样的次序）——
            // 排序键与流的次序不同的时候尤其如此
            let mut delivered: Vec<Vec<Value>> = Vec::new();
            let r = db.execute_prepared(q, vec![]).unwrap();
            let out = r
                .for_each(
                    |_cols: &[String], row: &Vec<Value>| {
                        delivered.push(row.clone());
                        Ok::<_, motedb::MoteDBError>(motedb::StreamingControl::Continue)
                    },
                    Some(max),
                )
                .unwrap();
            assert_eq!(
                delivered,
                all[..max.min(total)].to_vec(),
                "{q} with max_rows={max}: delivered rows"
            );
            assert_eq!(
                out.rows_processed,
                max.min(total),
                "{q} with max_rows={max}: rows_processed"
            );
            assert_eq!(
                out.has_more,
                total > max,
                "{q} with max_rows={max}: has_more"
            );
            checked += 1;
        }
        let r = db.execute_prepared(q, vec![]).unwrap();
        let out = r
            .for_each(
                |_cols: &[String], _row: &Vec<Value>| {
                    Ok::<_, motedb::MoteDBError>(motedb::StreamingControl::Continue)
                },
                None,
            )
            .unwrap();
        assert_eq!(out.rows_processed, total, "{q} without max_rows");
        assert!(!out.has_more, "{q} without max_rows: has_more");
    }
    assert_eq!(checked, shapes.len() * 6);

    // 回调中途 Break: 只算交付过的行; 没走到上限就不知道还有没有, 不报
    let r = db
        .execute_prepared("SELECT id FROM t ORDER BY id", vec![])
        .unwrap();
    let mut n = 0usize;
    let out = r
        .for_each(
            |_cols: &[String], _row: &Vec<Value>| {
                n += 1;
                Ok::<_, motedb::MoteDBError>(if n == 5 {
                    motedb::StreamingControl::Break
                } else {
                    motedb::StreamingControl::Continue
                })
            },
            Some(50),
        )
        .unwrap();
    assert_eq!(out.rows_processed, 5);
}

/// `for_each` 配 `ORDER BY`: 交付的行是排好序的结果集里的前几行 —— 不是流里先到的几行。
/// 流的次序（key 序）与排序键不同的语句上, 此前没有 LIMIT 的排序只拿先到的 max_rows
/// 行去排, 有 LIMIT 的那条 Top-K 路径留下的是另一批行。
#[test]
fn for_each_ordered_delivers_the_leading_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let db = Database::create(tmp.path().join("fe2.mote")).unwrap();
    sql(&db, "CREATE TABLE t (id INT PRIMARY KEY, g INT)");
    let mut values = String::new();
    for i in 0..300i64 {
        if i > 0 {
            values.push(',');
        }
        // g 在 0..7 之间来回摆动, 按 g 排序之后的次序与 key 序差得很远
        values.push_str(&format!("({}, {})", i, (i * 7919 % 700) / 100));
    }
    db.execute(&format!("INSERT INTO t VALUES {values}"))
        .unwrap()
        .materialize()
        .unwrap();
    // 排序列不在 SELECT 列表里的语句走的是带排序的流式结果（排序列都在输出里时各条快路径
    // 直接给出排好序的行, `for_each` 拿到的已经是最终结果）
    for q in [
        "SELECT id, g FROM t ORDER BY g, id",
        "SELECT id, g FROM t ORDER BY g DESC, id DESC",
        "SELECT id FROM t ORDER BY g, id",
        "SELECT id FROM t ORDER BY g DESC, id DESC",
        "SELECT id FROM t ORDER BY g DESC, id DESC LIMIT 40",
        "SELECT id FROM t ORDER BY g, id LIMIT 40 OFFSET 25",
        "SELECT DISTINCT g FROM t ORDER BY g DESC",
    ] {
        let all = rows_of(&db, q);
        assert!(!all.is_empty(), "{q}");
        for max in [1usize, 7, all.len() / 2, all.len()] {
            let mut delivered: Vec<Vec<Value>> = Vec::new();
            let out = db
                .execute_prepared(q, vec![])
                .unwrap()
                .for_each(
                    |_cols: &[String], row: &Vec<Value>| {
                        delivered.push(row.clone());
                        Ok::<_, motedb::MoteDBError>(motedb::StreamingControl::Continue)
                    },
                    Some(max),
                )
                .unwrap();
            assert_eq!(
                delivered,
                all[..max].to_vec(),
                "{q} with max_rows={max}: delivered rows"
            );
            assert_eq!(out.rows_processed, max);
            assert_eq!(out.has_more, all.len() > max, "{q} with max_rows={max}");
        }
    }
}

/// 时间索引文件丢了（或者坏了）之后, 重开再 `checkpoint_full`（关库时走的也是它）会从
/// 数据里重建它。列存的表有不止一段时也要读得到 —— 重建不能依赖"整张表合并成一段"的
/// 那份旧视图。
#[test]
fn timestamp_index_rebuild_reads_multisegment_tables() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("rebuild.mote");
    {
        let db = Database::create(&path).unwrap();
        sql(
            &db,
            "CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP, v INT)",
        );
        for i in 0..100i64 {
            db.insert_row(
                "t",
                vec![
                    Value::Integer(i),
                    Value::Timestamp(Timestamp::from_micros(1_000_000 + i)),
                    Value::Integer(i),
                ],
            )
            .unwrap();
        }
        db.checkpoint().unwrap();
    }
    // 第二次打开: 在 100 行的底上再写 3 行（每行一段）, checkpoint 只并尾巴 —— 表是
    // [底, 尾巴] 两段
    {
        let db = Database::open(&path).unwrap();
        for i in 100..103i64 {
            db.insert_row(
                "t",
                vec![
                    Value::Integer(i),
                    Value::Timestamp(Timestamp::from_micros(1_000_000 + i)),
                    Value::Integer(i),
                ],
            )
            .unwrap();
        }
        db.checkpoint().unwrap();
        assert_eq!(ids(&db, i64::MIN, i64::MAX).len(), 103);
        db.close().unwrap();
    }
    let seg_dir = path.join("columnar_ms").join("t");
    let ssts = std::fs::read_dir(&seg_dir)
        .unwrap()
        .filter(|e| {
            e.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|x| x == "sst")
        })
        .count();
    assert_eq!(ssts, 2, "the table must be two segments for this test");

    // 丢掉时间索引, 重开, 带索引重建的 checkpoint（`checkpoint_full`, 关库时走的也是它）
    std::fs::remove_file(path.join("indexes").join("timestamp.idx")).unwrap();
    let db = Database::open(&path).unwrap();
    assert_eq!(ids(&db, i64::MIN, i64::MAX).len(), 0, "index is gone");
    db.checkpoint_full().unwrap();
    let got = ids(&db, i64::MIN, i64::MAX);
    let want: BTreeSet<i64> = (0..103).collect();
    assert_eq!(got, want, "rebuilt timestamp index after checkpoint");
    // 再开一次: 重建的结果是持久化的
    db.close().unwrap();
    let db = Database::open(&path).unwrap();
    assert_eq!(ids(&db, i64::MIN, i64::MAX), want);
}

/// 🔴 0.18.8: `Database::create_text_index_with_tokenizer`, 同 SQL 的 `USING TOKENIZER`;
/// 分词器随索引落盘, 重开之后还是它（见 `test_text_index_tokenizer`）。
#[test]
fn the_database_wrapper_lets_a_text_index_choose_its_tokenizer() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE zh (id INT PRIMARY KEY, content TEXT)")
        .unwrap();
    db.execute("INSERT INTO zh VALUES (1, '机器人控制系统'), (2, '传感器数据采集')")
        .unwrap();
    db.create_text_index_with_tokenizer("zh_content", Some(("ngram".into(), Some(2))))
        .unwrap();
    let ids = |db: &Database, term: &str| -> Vec<i64> {
        let mut ids: Vec<i64> = db
            .query(&format!("SELECT id FROM zh WHERE MATCH(content, '{term}')"))
            .unwrap()
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                other => panic!("{term}: {other:?}"),
            })
            .collect();
        ids.sort_unstable();
        ids
    };
    assert_eq!(ids(&db, "器人"), vec![1], "cut into bigrams");
    assert_eq!(ids(&db, "数据"), vec![2]);
    db.close().unwrap();

    let db = Database::open(dir.path()).unwrap();
    assert_eq!(ids(&db, "器人"), vec![1], "still bigrams after a reopen");
    // 已有的索引: 什么都不做, 也不换分词器。
    db.create_text_index_with_tokenizer("zh_content", Some(("ngram".into(), Some(3))))
        .unwrap();
    assert_eq!(ids(&db, "器人"), vec![1]);
    db.close().unwrap();
}

/// 🔴 0.18.8: `Database::forget_missing_segments` —— SQL `ALTER TABLE … FORGET MISSING
/// SEGMENTS` 的 Rust API（见 `test_missing_segment_settlement`）。
#[test]
fn the_rust_api_gives_up_missing_segments_and_says_which() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
        .unwrap();
    for id in 0..40 {
        db.execute(&format!("INSERT INTO t VALUES ({id}, {})", id + 1))
            .unwrap();
        if id == 29 {
            db.checkpoint().unwrap();
        }
    }
    db.close().unwrap();
    let dir_t = root.join("columnar_ms").join("t");
    std::fs::remove_file(dir_t.join("0000000002.sst")).unwrap();

    let db = Database::open(root).unwrap();
    assert!(
        db.forget_missing_segments("nope")
            .unwrap_err()
            .to_string()
            .contains("'nope'"),
        "the table's name is in the error"
    );
    assert_eq!(db.forget_missing_segments("t").unwrap(), vec![2]);
    assert_eq!(
        db.forget_missing_segments("t").unwrap(),
        Vec::<u64>::new(),
        "nothing left to give up"
    );
    db.execute("INSERT INTO t VALUES (31, 999)").unwrap();
    assert_eq!(sql(&db, "SELECT * FROM t"), 31);
    db.close().unwrap();
}

/// 只读打开的库上不了结（它要写清单）。文件在库开着的时候放回来: 没有什么可了结的 ——
/// 这一段还没有加载, 关库重开才加载, 行都在。
#[test]
fn the_rust_api_gives_up_nothing_on_a_read_only_database_or_a_file_that_came_back() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
        .unwrap();
    for id in 0..40 {
        db.execute(&format!("INSERT INTO t VALUES ({id}, {})", id + 1))
            .unwrap();
        if id == 29 {
            db.checkpoint().unwrap();
        }
    }
    db.close().unwrap();

    let reader = Database::open_with_config(
        root,
        motedb::DBConfig {
            read_only: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        reader
            .forget_missing_segments("t")
            .unwrap_err()
            .to_string()
            .contains("read-only"),
        "a read-only database does not write its manifest"
    );
    reader.close().unwrap();

    let tail = root.join("columnar_ms").join("t").join("0000000002.sst");
    let bytes = std::fs::read(&tail).unwrap();
    std::fs::remove_file(&tail).unwrap();
    let db = Database::open(root).unwrap();
    std::fs::write(&tail, &bytes).unwrap();
    assert_eq!(
        db.forget_missing_segments("t").unwrap(),
        Vec::<u64>::new(),
        "the file is back but not loaded: nothing is given up"
    );
    assert!(db.execute("INSERT INTO t VALUES (31, 999)").is_err());
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(sql(&db, "SELECT * FROM t"), 40);
    assert_eq!(db.forget_missing_segments("t").unwrap(), Vec::<u64>::new());
    db.close().unwrap();
}
