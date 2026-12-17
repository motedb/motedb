//! 列索引与表一致: 建索引之前的行、之后的写入、批量里的 NULL、重开之后。
//!
//! 0.18.6 及以前:
//! * BOOLEAN / TIMESTAMP / DATE 列上的列索引是坏的 —— 建索引时已有的行不进索引
//!   (`query_by_column` 在 100 行的表上返回 0 个), DATE 列上每次写入都失败;
//! * 批量写入里只要有一行在被索引的列上是 NULL, 整批不进索引; 小批量更是整批跳过
//!   列索引 —— 大表上走索引的 `SELECT … WHERE tag = 'a'` 不报错地少返回 14000 行;
//! * 每次 `open()` 都把每一个列索引按表重写一遍, 连干净关闭刚落盘过的也重写。

use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

fn index_file(root: &Path, name: &str) -> PathBuf {
    root.join("indexes").join(format!("column_{name}.idx"))
}

fn set_mtime_old(path: &Path) -> std::time::SystemTime {
    use std::time::{Duration, SystemTime};
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_modified(old).unwrap();
    old
}

fn mtime(path: &Path) -> std::time::SystemTime {
    std::fs::metadata(path).unwrap().modified().unwrap()
}

fn seed(db: &Database, rows: i64) {
    for i in 0..rows {
        db.execute(&format!("INSERT INTO t VALUES ({i}, 'a')"))
            .unwrap();
    }
}

/// BOOLEAN / TIMESTAMP / DATE 列上的列索引: 建索引时已有的行在索引里, 之后的写入
/// 进索引, 重开之后还是对的。期望值由测试里的模型算出来。
#[test]
fn boolean_timestamp_and_date_columns_are_indexed() {
    /// id, flag, id (for ts and cat), d is set
    #[derive(Clone)]
    struct Row {
        id: i64,
        flag: bool,
        d: bool,
    }
    let model: Vec<Row> = (0..110)
        .map(|id| Row {
            id,
            flag: id % 2 == 0,
            d: true,
        })
        .collect();

    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    let db = Database::create(&root).unwrap();
    db.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, flag BOOLEAN, ts TIMESTAMP, d DATE, cat TEXT, n INT)",
    )
    .unwrap();
    let insert = |db: &Database, id: i64| {
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, {}, '2026-01-01T00:00:{:02}Z', '2026-03-15', 'c{}', {})",
            id % 2 == 0,
            id % 60,
            id % 10,
            id % 50
        ))
        .unwrap();
    };
    for row in &model[..100] {
        insert(&db, row.id);
    }

    let check = |db: &Database, when: &str, live: &[Row]| {
        let count = |column: &str, value: &Value| {
            let mut ids = db
                .query_by_column("t", column, value)
                .unwrap_or_else(|e| panic!("{when}: {column}: {e}"));
            ids.sort_unstable();
            ids.dedup();
            ids
        };
        let ids_of = |want: &dyn Fn(&Row) -> bool| -> Vec<u64> {
            let mut v: Vec<u64> = live
                .iter()
                .filter(|r| want(r))
                .map(|r| r.id as u64)
                .collect();
            v.sort_unstable();
            v
        };
        let cases: [(&str, Value, Vec<u64>); 6] = [
            ("flag", Value::Bool(true), ids_of(&|r| r.flag)),
            ("flag", Value::Bool(false), ids_of(&|r| !r.flag)),
            (
                "ts",
                text("2026-01-01T00:00:05Z"),
                ids_of(&|r| r.id % 60 == 5),
            ),
            (
                "ts",
                Value::Timestamp(motedb::types::Timestamp::from_micros(1_767_225_605_000_000)),
                ids_of(&|r| r.id % 60 == 5),
            ),
            ("d", text("2026-03-15"), ids_of(&|r| r.d)),
            ("cat", text("c3"), ids_of(&|r| r.id % 10 == 3)),
        ];
        for (column, value, want) in &cases {
            assert_eq!(&count(column, value), want, "{when}: {column} = {value:?}");
        }
        for (sql, want) in [
            ("SELECT id FROM t WHERE flag = true", ids_of(&|r| r.flag)),
            ("SELECT id FROM t WHERE flag = false", ids_of(&|r| !r.flag)),
            (
                "SELECT id FROM t WHERE ts = '2026-01-01 00:00:05'",
                ids_of(&|r| r.id % 60 == 5),
            ),
            ("SELECT id FROM t WHERE d = '2026-03-15'", ids_of(&|r| r.d)),
        ] {
            let mut got: Vec<u64> = db
                .query(sql)
                .unwrap()
                .iter()
                .map(|r| match r[0] {
                    Value::Integer(i) => i as u64,
                    ref other => panic!("{other:?}"),
                })
                .collect();
            got.sort_unstable();
            assert_eq!(got, want, "{when}: {sql}");
        }
    };

    for statement in [
        "CREATE INDEX t_flag ON t (flag) USING COLUMN",
        "CREATE INDEX t_ts ON t (ts) USING COLUMN",
        "CREATE INDEX t_d ON t (d) USING COLUMN",
        "CREATE INDEX t_cat ON t (cat) USING COLUMN",
    ] {
        db.execute(statement).unwrap();
    }
    check(&db, "after CREATE INDEX", &model[..100]);

    for row in &model[100..] {
        insert(&db, row.id);
    }
    // UPDATE away from a value, back to it, and to NULL; DELETE.
    db.execute("UPDATE t SET flag = false WHERE id = 0")
        .unwrap();
    db.execute("UPDATE t SET flag = true WHERE id = 1").unwrap();
    db.execute("UPDATE t SET d = NULL WHERE id = 2").unwrap();
    db.execute("DELETE FROM t WHERE id = 4").unwrap();
    let mut live: Vec<Row> = model.clone();
    live[0].flag = false;
    live[1].flag = true;
    live[2].d = false;
    live.remove(4);
    check(&db, "after writes", &live);

    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    check(&db, "after reopen", &live);
    let _ = db.close();
}

/// 批量写入: 带 NULL 的批, 行进索引、NULL 不进; 小批量也进。走索引的查询不丢行。
#[test]
fn batches_with_nulls_are_indexed() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    let db = Database::create(&root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
        .unwrap();
    db.execute("CREATE INDEX t_tag ON t (tag) USING COLUMN")
        .unwrap();
    db.execute("INSERT INTO t VALUES (0, 'a')").unwrap();

    // A small batch (per-row path).
    let rows: Vec<Vec<Value>> = (1..7)
        .map(|i| {
            vec![
                Value::Integer(i),
                if i % 2 == 0 { text("a") } else { Value::Null },
            ]
        })
        .collect();
    db.insert_rows("t", rows).unwrap();
    let mut ids = db.query_by_column("t", "tag", &text("a")).unwrap();
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 2, 4, 6], "small batch");

    // Multi-row INSERT with a NULL in it.
    db.execute("INSERT INTO t (id, tag) VALUES (10, 'a'), (11, NULL), (12, 'a')")
        .unwrap();
    let ids = db.query_by_column("t", "tag", &text("a")).unwrap().len();
    assert_eq!(ids, 6, "multi-row INSERT");

    // A large batch (the fast path), on a table big enough for the planner
    // to pick the index: 14000 rows of 'a' with 14000 NULLs between them.
    let rows: Vec<Vec<Value>> = (1000..30_000)
        .map(|i| {
            vec![
                Value::Integer(i),
                if i % 2 == 0 { text("b") } else { Value::Null },
            ]
        })
        .collect();
    db.insert_rows("t", rows).unwrap();
    let ids = db.query_by_column("t", "tag", &text("b")).unwrap().len();
    assert_eq!(ids, 14_500, "large batch");
    let found = db.query("SELECT id FROM t WHERE tag = 'b'").unwrap().len();
    let counted = match db.query("SELECT COUNT(*) FROM t WHERE tag = 'b'").unwrap()[0][0].clone() {
        Value::Integer(n) => n,
        other => panic!("{other:?}"),
    };
    assert_eq!(found as i64, 14_500, "SELECT through the index");
    assert_eq!(counted, 14_500);

    // Deleting and updating through the index keeps it right.
    db.execute("DELETE FROM t WHERE id = 2").unwrap();
    db.execute("UPDATE t SET tag = NULL WHERE id = 4").unwrap();
    db.execute("UPDATE t SET tag = 'a' WHERE id = 1001")
        .unwrap();
    let mut ids = db.query_by_column("t", "tag", &text("a")).unwrap();
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 6, 10, 12, 1001]);
    let _ = db.close();
}

/// 干净关闭再打开: 索引文件原样使用, 一个字节都不重写。
#[test]
fn a_clean_reopen_uses_the_index_file_as_it_is() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    {
        let db = Database::create(&root).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX t_tag ON t (tag) USING COLUMN")
            .unwrap();
        seed(&db, 300);
        db.close().unwrap();
    }
    let path = index_file(&root, "t_tag");
    assert!(path.exists());
    let old = set_mtime_old(&path);
    let bytes_before = std::fs::read(&path).unwrap();

    let db = Database::open(&root).unwrap();
    assert_eq!(
        mtime(&path),
        old,
        "a current index file is not rewritten on open"
    );
    assert_eq!(
        db.query_by_column("t", "tag", &text("a")).unwrap().len(),
        300
    );
    // Nor by a checkpoint, a close and a second open that changed nothing.
    db.checkpoint().unwrap();
    assert_eq!(
        mtime(&path),
        old,
        "nothing changed: checkpoint writes nothing"
    );
    db.close().unwrap();
    assert_eq!(mtime(&path), old, "nothing changed: close writes nothing");
    assert_eq!(std::fs::read(&path).unwrap(), bytes_before);

    let db = Database::open(&root).unwrap();
    db.execute("INSERT INTO t VALUES (300, 'a')").unwrap();
    db.execute("UPDATE t SET tag = 'b' WHERE id = 0").unwrap();
    db.close().unwrap();
    assert_ne!(mtime(&path), old, "a changed index is written at close");

    let db = Database::open(&root).unwrap();
    let mut ids = db.query_by_column("t", "tag", &text("a")).unwrap();
    ids.sort_unstable();
    assert_eq!(ids.len(), 300);
    assert_eq!(ids[0], 1);
    assert_eq!(*ids.last().unwrap(), 300);
    assert_eq!(db.query_by_column("t", "tag", &text("b")).unwrap(), vec![0]);
    let _ = db.close();
}

/// 直接 Drop（没有调 close）: 落盘发生在 Drop 里, 重开时索引是全的, 文件照样不用重写。
#[test]
fn dropping_without_close_leaves_a_current_index_file() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    {
        let db = Database::create(&root).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX t_tag ON t (tag) USING COLUMN")
            .unwrap();
        seed(&db, 200);
        db.checkpoint().unwrap();
        // Everything after the checkpoint lives only in memory until Drop.
        seed2(&db, 200..260);
        drop(db);
    }
    let path = index_file(&root, "t_tag");
    let old = set_mtime_old(&path);

    let db = Database::open(&root).unwrap();
    assert_eq!(
        db.query_by_column("t", "tag", &text("a")).unwrap().len(),
        260,
        "the rows written after the last checkpoint are in the index"
    );
    assert_eq!(
        mtime(&path),
        old,
        "and the file was already complete — it is used as it is"
    );
    let _ = db.close();
}

fn seed2(db: &Database, range: std::ops::Range<i64>) {
    for i in range {
        db.execute(&format!("INSERT INTO t VALUES ({i}, 'a')"))
            .unwrap();
    }
}

/// 索引文件说的条目数与表对不上（这里: 换回一份旧的）: 按表重建, 之后是全的。
#[test]
fn an_index_file_that_disagrees_with_the_table_is_rebuilt() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    {
        let db = Database::create(&root).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)")
            .unwrap();
        db.execute("CREATE INDEX t_tag ON t (tag) USING COLUMN")
            .unwrap();
        seed(&db, 100);
        db.close().unwrap();
    }
    let path = index_file(&root, "t_tag");
    let older = std::fs::read(&path).unwrap();

    let db = Database::open(&root).unwrap();
    seed2(&db, 100..300);
    db.close().unwrap();
    assert_ne!(
        std::fs::read(&path).unwrap().len(),
        older.len(),
        "the index grew with the table"
    );
    std::fs::write(&path, &older).unwrap();
    let old = set_mtime_old(&path);

    let db = Database::open(&root).unwrap();
    assert_eq!(
        db.query_by_column("t", "tag", &text("a")).unwrap().len(),
        300,
        "rebuilt from the table"
    );
    assert_ne!(mtime(&path), old);
    let _ = db.close();
}

/// 文件被截短 / 损坏: 照旧按表重建（0.18.7 起的行为, 这里守着它不回退）。
#[test]
fn a_damaged_index_file_is_rebuilt() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    {
        let db = Database::create(&root).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)")
            .unwrap();
        db.execute("CREATE INDEX t_n ON t (n) USING COLUMN")
            .unwrap();
        db.execute("INSERT INTO t VALUES (0, 1), (1, 2), (2, 3)")
            .unwrap();
        db.close().unwrap();
    }
    let path = index_file(&root, "t_n");
    let len = std::fs::metadata(&path).unwrap().len();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(len / 3).unwrap();
    drop(file);

    let db = Database::open(&root).unwrap();
    assert_eq!(
        db.query_by_column("t", "n", &Value::Integer(3)).unwrap(),
        vec![2]
    );
    let _ = db.close();
}

/// 列索引放不下的列类型: 建索引直接报错, 什么都不留下。
#[test]
fn a_column_index_on_an_unsupported_column_is_refused() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    let db = Database::create(&root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, b BLOB, v VECTOR(3), g GEOMETRY)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, X'0102', '[1,2,3]', POINT3D(1, 2, 3))")
        .unwrap();

    for (name, column) in [("t_b", "b"), ("t_v", "v")] {
        let err = db
            .execute(&format!("CREATE INDEX {name} ON t ({column}) USING COLUMN"))
            .err()
            .unwrap_or_else(|| panic!("{column} cannot have a column index"));
        let msg = err.to_string();
        assert!(msg.contains("column index"), "{msg}");
        assert!(msg.contains("t"), "{msg}");
        assert!(db.query_by_column("t", column, &Value::Integer(1)).is_err());
        assert!(!index_file(&root, name).exists(), "no file is left behind");
    }
    // The Rust API names the table and column itself, so it refuses them
    // directly.
    for column in ["b", "v", "g"] {
        let err = db
            .create_column_index("t", column)
            .err()
            .unwrap_or_else(|| panic!("rust api: {column} cannot have a column index"));
        assert!(err.to_string().contains("column index"), "{column}: {err}");
        assert!(!index_file(&root, &format!("t.{column}")).exists());
    }
    // A GEOMETRY column is not refused by the statement: it gets the spatial
    // index that column type calls for, never a column index.
    db.execute("CREATE INDEX t_g ON t (g) USING COLUMN")
        .unwrap();
    assert!(db.query_by_column("t", "g", &Value::Integer(1)).is_err());
    assert!(!index_file(&root, "t_g").exists(), "no column index file");
    // The table itself is fine.
    assert_eq!(db.query("SELECT COUNT(*) FROM t").unwrap().len(), 1);
    let _ = db.close();
}

/// 键按列存下来的值算: FLOAT 列里的 `-0.0` 与 `0.0` 是同一个值, 整数写法和小数写法查得到彼此。
#[test]
fn keys_come_from_the_stored_value() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, x FLOAT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (0, -0.0), (1, 0.0), (2, 5), (3, 5.5)")
        .unwrap();
    db.execute("CREATE INDEX t_x ON t (x) USING COLUMN")
        .unwrap();
    let mut ids = db.query_by_column("t", "x", &Value::Float(0.0)).unwrap();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![0, 1],
        "-0.0 and 0.0 are one value, before and after the index"
    );
    let ids = db.query_by_column("t", "x", &Value::Integer(5)).unwrap();
    assert_eq!(ids, vec![2], "an integer spelling of a FLOAT value");
    let ids = db.query_by_column("t", "x", &Value::Float(5.5)).unwrap();
    assert_eq!(ids, vec![3]);
    assert_eq!(db.query("SELECT id FROM t WHERE x = 0").unwrap().len(), 2);
    let _ = db.close();
}

fn ids_of(db: &Database, sql: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = db
        .query(sql)
        .unwrap()
        .iter()
        .map(|r| match r[0] {
            Value::Integer(i) => i,
            ref other => panic!("{sql}: {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// 索引里键的顺序就是数的顺序: 0 以下的数、1970 年之前的时间戳和日期, 范围查询查得到。
///
/// 0.18.6 及以前键是裸的大端 i64, 按字节比较时负数排在所有非负数之后 —— 索引里的顺序是
/// `0, 1, …, -2, -1`。等值查得到, 范围查不到: `x BETWEEN -5 AND 5` 只给出 0..5 的行,
/// `x < 0` 一行都不给。
#[test]
fn keys_keep_the_order_of_numbers_below_zero() {
    use motedb::types::{Date, Timestamp};
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("t.mote");
    let db = Database::create(&root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, x INT, ts TIMESTAMP, d DATE)")
        .unwrap();
    // x = i, ts = i seconds around the epoch, d = i days around the epoch;
    // the ids are 100..=120, so a row id is never negative itself
    for i in -10..=10 {
        db.insert_row(
            "t",
            vec![
                Value::Integer(i + 100),
                Value::Integer(i),
                Value::Timestamp(Timestamp::from_micros(i * 1_000_000)),
                Value::Date(Date::from_days(i as i32)),
            ],
        )
        .unwrap();
    }
    for column in ["x", "ts", "d"] {
        db.execute(&format!(
            "CREATE INDEX t_{column} ON t ({column}) USING COLUMN"
        ))
        .unwrap();
    }
    // ids are the x value plus 100
    fn ids_of_x(xs: impl Iterator<Item = i64>) -> Vec<i64> {
        xs.map(|x| x + 100).collect()
    }
    let below_zero = ids_of_x(-10..0);
    let around_zero = ids_of_x(-5..=5);

    let ids_in = |column: &str, lo: Value, hi: Value| -> Vec<i64> {
        let mut ids: Vec<i64> = db
            .query_by_column_range("t", column, &lo, &hi)
            .unwrap()
            .iter()
            .map(|&id| id as i64)
            .collect();
        ids.sort_unstable();
        ids
    };
    assert_eq!(
        ids_in("x", Value::Integer(-5), Value::Integer(5)),
        around_zero,
        "x BETWEEN -5 AND 5"
    );
    assert_eq!(
        ids_in("x", Value::Integer(i64::MIN), Value::Integer(0)),
        ids_of_x(-10..=0),
        "x up to 0"
    );
    assert_eq!(
        ids_in(
            "ts",
            Value::Timestamp(Timestamp::from_micros(-3_000_000)),
            Value::Timestamp(Timestamp::from_micros(3_000_000))
        ),
        ids_of_x(-3..=3),
        "ts BETWEEN -3 s AND 3 s"
    );
    assert_eq!(
        ids_in(
            "d",
            Value::Date(Date::from_days(-100_000)),
            Value::Date(Date::from_days(0))
        ),
        ids_of_x(-10..=0),
        "d up to 1970-01-01"
    );

    let check = |db: &Database, when: &str| {
        assert_eq!(
            ids_of(db, "SELECT id FROM t WHERE x BETWEEN -5 AND 5"),
            around_zero,
            "{when}"
        );
        assert_eq!(
            ids_of(db, "SELECT id FROM t WHERE x < 0"),
            below_zero,
            "{when}"
        );
        assert_eq!(
            ids_of(db, "SELECT id FROM t WHERE x > -3"),
            ids_of_x(-2..=10),
            "{when}"
        );
        assert_eq!(
            ids_of(db, "SELECT id FROM t WHERE x >= -2 AND x <= 2"),
            ids_of_x(-2..=2),
            "{when}"
        );
        assert_eq!(
            ids_of(db, "SELECT id FROM t WHERE ts < '1970-01-01 00:00:00'"),
            below_zero,
            "{when}"
        );
        assert_eq!(
            ids_of(
                db,
                "SELECT id FROM t WHERE ts BETWEEN '1969-12-31 23:59:57' AND '1970-01-01 00:00:03'"
            ),
            ids_of_x(-3..=3),
            "{when}"
        );
        assert_eq!(
            ids_of(db, "SELECT id FROM t WHERE d < '1970-01-01'"),
            below_zero,
            "{when}"
        );
        assert_eq!(
            ids_of(
                db,
                "SELECT id FROM t WHERE d BETWEEN '1969-12-30' AND '1970-01-01'"
            ),
            ids_of_x(-2..=0),
            "{when}"
        );
    };
    check(&db, "before checkpoint");
    db.checkpoint().unwrap();
    check(&db, "after checkpoint");
    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    check(&db, "after reopen");
    let _ = db.close();
}
