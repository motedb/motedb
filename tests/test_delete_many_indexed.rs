//! 一次删很多行: 列索引按页合并着写, 不再一行写一页。
//!
//! 表上有列索引时, 每删一行都要把它在索引里的那一项拿掉; B+ 树拿掉一个键的做法是读出键所在的
//! 叶子页、去掉这个键、把整页 (~4 KB) 追加到索引文件末尾。0.18.7 和此后的 HEAD 上,
//! `remove_row_from_indexes` 一行一行地做:
//!
//!     CREATE TABLE readings (id INT PRIMARY KEY, device TEXT, v INT);
//!     -- 15 万行, device = dev{id % 50}; CREATE INDEX device_idx ON readings(device)
//!     DELETE FROM readings WHERE id >= 100000 AND id < 110000          -- 1 万行
//!         有索引 11.6 秒, 索引文件长了 39 MB; 同样这一万行, 没建索引 0.12 秒
//!
//! 现在: 一条语句里要删的项先收齐, 按索引一次下树 —— 每个叶子页只写一次（TTL 清理的一批、
//! 事务提交时的一批、改了被索引的列之后攒到 drain 的那批走的是同一条路）。结果不变: 删掉的行
//! 查不到, 留下的行照旧, 重开之后也是。
//!
//! 第一条在未修改的 0.18.7 与上一个提交上复现（索引文件长了 21,468,028 字节）; 其余守着结果不变:
//! 逐行删（老路的单行入口）、一条语句删、事务里删三种删法给出同一张表和同样的索引答案, 并且与
//! 测试自己按规则算出来的存留行逐条一致 —— checkpoint 重开、再删一轮、改一轮被索引的列之后也是。

use motedb::types::Value;
use motedb::{Database, DurabilityLevel};
use tempfile::TempDir;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn count(db: &Database, sql: &str) -> i64 {
    let rows = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    match &rows[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{sql}: {other:?}"),
    }
}

/// Size of the file of column index `index_name`.
fn index_size(root: &std::path::Path, index_name: &str) -> u64 {
    std::fs::metadata(
        root.join("indexes")
            .join(format!("column_{index_name}.idx")),
    )
    .unwrap()
    .len()
}

/// `readings (id INT PRIMARY KEY, device TEXT, v INT)`: `rows` rows, `device` = `dev{id % 50}`,
/// a column index on `device`.
fn readings(db: &Database, rows: i64) {
    exec(
        db,
        "CREATE TABLE readings (id INT PRIMARY KEY, device TEXT, v INT)",
    );
    let values: Vec<String> = (0..rows)
        .map(|i| format!("({i}, 'dev{}', {})", i % 50, i % 80))
        .collect();
    for chunk in values.chunks(2000) {
        exec(
            db,
            &format!("INSERT INTO readings VALUES {}", chunk.join(", ")),
        );
    }
    exec(db, "CREATE INDEX device_idx ON readings(device)");
}

const PAGE: u64 = 4096;

#[test]
fn deleting_many_rows_writes_each_index_page_once() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    readings(&db, 30_000);
    let before = index_size(dir.path(), "device_idx");
    exec(&db, "DELETE FROM readings WHERE id >= 10000 AND id < 20000");
    let grew = index_size(dir.path(), "device_idx") - before;
    // One page per leaf that lost keys — a few hundred. Not one page per
    // row: 10,000 pages, ~39 MB.
    assert!(
        grew <= 10_000 / 20 * PAGE,
        "the index file grew by {grew} bytes for 10,000 deleted rows"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM readings"), 20_000);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM readings WHERE device = 'dev3'"),
        400
    );
    // Text compares as text: dev4, dev40 … dev49, dev5 … dev9 — 16 of the 50.
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM readings WHERE device >= 'dev4'"),
        16 * 400
    );
    db.close().unwrap();
}

/// Three column indexes, NULLs among the indexed values, 6000 rows.
fn table(db: &Database) {
    exec(
        db,
        "CREATE TABLE t (id INT PRIMARY KEY, device TEXT, v INT, f FLOAT)",
    );
    let values: Vec<String> = (0..6000)
        .map(|i| {
            let (device, v, f) = parts(i);
            let device = device.map_or("NULL".to_string(), |d| format!("'{d}'"));
            let f = f.map_or("NULL".to_string(), |f| format!("{f:.3}"));
            format!("({i}, {device}, {v}, {f})")
        })
        .collect();
    for chunk in values.chunks(1000) {
        exec(db, &format!("INSERT INTO t VALUES {}", chunk.join(", ")));
    }
    for col in ["device", "v", "f"] {
        exec(db, &format!("CREATE INDEX {col}_idx ON t({col})"));
    }
}

/// The rows the deletes below pick out:
/// `id % 7 = 3`, `id BETWEEN 1000 AND 2499`, `device = 'dev4'`,
/// `f >= 0.25 AND f < 0.5`, and — in a transaction that commits — `v >= 40 AND v < 60`.
/// (`id < 500` is deleted in a transaction that is rolled back: those stay.)
fn is_deleted(i: i64) -> bool {
    i % 7 == 3
        || (1000..2500).contains(&i)
        || (i % 13 != 0 && i % 50 == 4)
        || (i % 17 != 0 && (25..50).contains(&(i % 100)))
        || (40..60).contains(&(i % 80))
}

/// What `sql` answers, as one line of text.
fn answer(db: &Database, sql: &str) -> String {
    match db.query(sql) {
        Ok(rows) => format!("{:?}", rows),
        Err(e) => format!("error: {e}"),
    }
}

/// Point lookups and ranges over the three indexed columns, with and without NULL.
fn queries() -> Vec<String> {
    let mut q = vec![
        "SELECT id FROM t ORDER BY id".to_string(),
        "SELECT COUNT(*) FROM t".to_string(),
        "SELECT id FROM t WHERE device IS NULL ORDER BY id".to_string(),
        "SELECT id FROM t WHERE device IN ('dev1', 'dev2', 'dev49') ORDER BY id".to_string(),
        "SELECT id FROM t WHERE device >= 'dev4' AND device < 'dev6' ORDER BY id".to_string(),
        "SELECT id FROM t WHERE v BETWEEN 20 AND 29 ORDER BY id".to_string(),
        "SELECT id FROM t WHERE v >= 70 OR v < 5 ORDER BY id".to_string(),
        "SELECT id FROM t WHERE f >= 0.25 AND f < 0.5 ORDER BY id".to_string(),
        "SELECT id FROM t WHERE f >= 0.9 ORDER BY id".to_string(),
        "SELECT id FROM t WHERE f < 0.05 ORDER BY id".to_string(),
        "SELECT id FROM t WHERE f IS NULL ORDER BY id".to_string(),
        "SELECT COUNT(*) FROM t WHERE device = 'dev7' AND v > 40".to_string(),
    ];
    for d in 0..50 {
        q.push(format!(
            "SELECT id FROM t WHERE device = 'dev{d}' ORDER BY id"
        ));
    }
    for v in 0..80 {
        q.push(format!("SELECT id FROM t WHERE v = {v} ORDER BY id"));
    }
    for h in 0..100 {
        q.push(format!("SELECT id FROM t WHERE f = {h}.{h:02} ORDER BY id"));
    }
    q
}

/// What `table` put in the row `i` was created from: device, v, f.
type Row = (Option<String>, i64, Option<f64>);

fn parts(i: i64) -> Row {
    (
        (i % 13 != 0).then(|| format!("dev{}", i % 50)),
        i % 80,
        (i % 17 != 0).then(|| (i % 100) as f64 / 100.0),
    )
}

/// The rows that are left, by id.
type Left = std::collections::BTreeMap<i64, Row>;

/// The line of one row: the ids among the rows left that `pick` accepts.
fn ids(left: &Left, pick: impl Fn(&Row) -> bool) -> String {
    let rows: Vec<Vec<Value>> = left
        .iter()
        .filter(|(_, r)| pick(r))
        .map(|(&i, _)| vec![Value::Integer(i)])
        .collect();
    format!("{rows:?}")
}

fn one_count(n: usize) -> String {
    format!("{:?}", vec![vec![Value::Integer(n as i64)]])
}

fn text(f: f64) -> String {
    let cents = (f * 100.0).round() as i64;
    format!("{}.{:02}", cents / 100, cents % 100)
}

/// What the queries must answer on the rows that are left.
fn expected(left: &Left, sql: &str) -> String {
    if sql == "SELECT COUNT(*) FROM t" {
        return one_count(left.len());
    }
    if sql == "SELECT COUNT(*) FROM t WHERE device = 'dev7' AND v > 40" {
        return one_count(
            left.values()
                .filter(|r| r.0.as_deref() == Some("dev7") && r.1 > 40)
                .count(),
        );
    }
    let between = |from: &str, to: &str| {
        sql.strip_prefix(from)
            .and_then(|s| s.strip_suffix(to))
            .map(str::to_string)
    };
    let device_eq = between("SELECT id FROM t WHERE device = '", "' ORDER BY id");
    let v_eq = between("SELECT id FROM t WHERE v = ", " ORDER BY id");
    let f_eq = between("SELECT id FROM t WHERE f = ", " ORDER BY id");
    let pick: Box<dyn Fn(&Row) -> bool> = if let Some(d) = device_eq {
        Box::new(move |r| r.0.as_deref() == Some(d.as_str()))
    } else if let Some(want) = v_eq {
        let want: i64 = want.parse().unwrap();
        Box::new(move |r| r.1 == want)
    } else if let Some(want) = f_eq {
        Box::new(move |r| r.2.as_ref().is_some_and(|f| text(*f) == want))
    } else {
        match sql {
            "SELECT id FROM t ORDER BY id" => Box::new(|_| true),
            "SELECT id FROM t WHERE device IS NULL ORDER BY id" => Box::new(|r| r.0.is_none()),
            "SELECT id FROM t WHERE device IN ('dev1', 'dev2', 'dev49') ORDER BY id" => {
                Box::new(|r| matches!(r.0.as_deref(), Some("dev1" | "dev2" | "dev49")))
            }
            "SELECT id FROM t WHERE device >= 'dev4' AND device < 'dev6' ORDER BY id" => {
                // As text: dev4, dev40 … dev49, dev5.
                Box::new(|r| {
                    r.0.as_deref()
                        .is_some_and(|d| ("dev4".."dev6").contains(&d))
                })
            }
            "SELECT id FROM t WHERE v BETWEEN 20 AND 29 ORDER BY id" => {
                Box::new(|r| (20..=29).contains(&r.1))
            }
            "SELECT id FROM t WHERE v >= 70 OR v < 5 ORDER BY id" => {
                Box::new(|r| r.1 >= 70 || r.1 < 5)
            }
            "SELECT id FROM t WHERE f >= 0.25 AND f < 0.5 ORDER BY id" => {
                Box::new(|r| r.2.is_some_and(|f| (0.25..0.5).contains(&f)))
            }
            "SELECT id FROM t WHERE f >= 0.9 ORDER BY id" => {
                Box::new(|r| r.2.is_some_and(|f| f >= 0.9))
            }
            "SELECT id FROM t WHERE f < 0.05 ORDER BY id" => {
                Box::new(|r| r.2.is_some_and(|f| f < 0.05))
            }
            "SELECT id FROM t WHERE f IS NULL ORDER BY id" => Box::new(|r| r.2.is_none()),
            _ => panic!("no expectation for {sql}"),
        }
    };
    ids(left, pick)
}

/// The queries asked of `db`, compared with what the rows left say they answer.
fn check(db: &Database, left: &Left, where_: &str) {
    for sql in queries() {
        assert_eq!(answer(db, &sql), expected(left, &sql), "{where_}: {sql}");
    }
}

/// The whole table, every column: the ways of deleting and updating below
/// must leave the same rows.
fn whole_table(db: &Database) -> String {
    answer(db, "SELECT id, device, v, f FROM t ORDER BY id")
}

#[test]
fn many_rows_deleted_together_leave_the_same_index_as_one_by_one() {
    let mut config = motedb::DBConfig::default();
    config.wal_config.durability_level = DurabilityLevel::NoSync; // thousands of single-row statements below

    // One by one — the single-row entry point each time.
    let dir_one = TempDir::new().unwrap();
    let one = Database::create_with_config(dir_one.path(), config.clone()).unwrap();
    table(&one);
    let mut left: Left = Left::new();
    for i in 0..6000 {
        if is_deleted(i) {
            exec(&one, &format!("DELETE FROM t WHERE id = {i}"));
        } else {
            left.insert(i, parts(i));
        }
    }
    check(&one, &left, "one by one");

    // Together — one statement per rule, the last one inside a transaction.
    let dir_many = TempDir::new().unwrap();
    let many = Database::create_with_config(dir_many.path(), config).unwrap();
    table(&many);
    exec(&many, "DELETE FROM t WHERE id % 7 = 3");
    exec(&many, "DELETE FROM t WHERE id BETWEEN 1000 AND 2499");
    exec(&many, "DELETE FROM t WHERE device = 'dev4'");
    exec(&many, "DELETE FROM t WHERE f >= 0.25 AND f < 0.5");
    exec(&many, "BEGIN");
    exec(&many, "DELETE FROM t WHERE v >= 40 AND v < 60");
    exec(&many, "COMMIT");
    exec(&many, "BEGIN");
    exec(&many, "DELETE FROM t WHERE id < 500");
    exec(&many, "ROLLBACK");
    check(&many, &left, "together");
    assert_eq!(whole_table(&many), whole_table(&one));

    // After a checkpoint and a reopen: the index files carry the same tree.
    one.close().unwrap();
    many.close().unwrap();
    let one = Database::open(dir_one.path()).unwrap();
    let many = Database::open(dir_many.path()).unwrap();
    check(&one, &left, "one by one, reopened");
    check(&many, &left, "together, reopened");
    assert_eq!(whole_table(&many), whole_table(&one));

    // Both ways again on the reopened table.
    for db in [&one, &many] {
        exec(db, "DELETE FROM t WHERE id > 4000");
        exec(db, "DELETE FROM t WHERE device IS NULL");
        exec(db, "DELETE FROM t WHERE id = 4");
        exec(db, "DELETE FROM t WHERE id = 4"); // already gone
    }
    left.retain(|&i, r| i <= 4000 && r.0.is_some() && i != 4);
    check(&one, &left, "one by one, reopened and deleted again");
    check(&many, &left, "together, reopened and deleted again");
    assert_eq!(whole_table(&many), whole_table(&one));

    // Updates that move the indexed values: the old entries go out — those of
    // a changed value when the index's buffer is drained, at the checkpoint.
    for db in [&one, &many] {
        exec(db, "UPDATE t SET device = 'dev1' WHERE v < 10");
        exec(db, "UPDATE t SET f = 0.5 WHERE id < 300");
        exec(db, "UPDATE t SET device = NULL WHERE id > 3000");
        db.checkpoint().unwrap();
    }
    for (&i, r) in left.iter_mut() {
        if r.1 < 10 {
            r.0 = Some("dev1".to_string());
        }
        if i < 300 {
            r.2 = Some(0.5);
        }
        if i > 3000 {
            r.0 = None;
        }
    }
    check(&one, &left, "one by one, updated");
    check(&many, &left, "together, updated");
    assert_eq!(whole_table(&many), whole_table(&one));
    // Once more without the indexes in the way of the answer: a scan.
    for db in [&one, &many] {
        exec(db, "DELETE FROM t WHERE f = 0.5");
        exec(db, "DELETE FROM t WHERE device = 'dev1' AND v >= 10");
    }
    left.retain(|_, r| r.2 != Some(0.5) && !(r.0.as_deref() == Some("dev1") && r.1 >= 10));
    check(&one, &left, "one by one, deleted after the updates");
    check(&many, &left, "together, deleted after the updates");
    assert_eq!(whole_table(&many), whole_table(&one));
    one.close().unwrap();
    many.close().unwrap();
}

#[test]
fn a_delete_inside_a_transaction_reaches_the_index_at_commit_only() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    readings(&db, 3000);
    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM readings WHERE device = 'dev9'");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM readings WHERE device = 'dev9'"),
        0
    );
    exec(&db, "ROLLBACK");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM readings WHERE device = 'dev9'"),
        60
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM readings"), 3000);

    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM readings WHERE device = 'dev9'");
    exec(&db, "COMMIT");
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM readings WHERE device = 'dev9'"),
        0
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM readings"), 2940);
    // The value is free again: new rows with it are found through the index.
    exec(
        &db,
        "INSERT INTO readings VALUES (3001, 'dev9', 1), (3002, 'dev9', 2)",
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM readings WHERE device = 'dev9'"),
        2
    );
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(dir.path()).unwrap();
    let rows = db
        .query("SELECT id FROM readings WHERE device = 'dev9' ORDER BY id")
        .unwrap();
    assert_eq!(format!("{rows:?}"), "[[Integer(3001)], [Integer(3002)]]");
    assert_eq!(count(&db, "SELECT COUNT(*) FROM readings"), 2_942);
    db.close().unwrap();
}
