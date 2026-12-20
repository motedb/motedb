//! 被拒绝的写不留痕迹。
//!
//! 表里有打不开的段（0.18.7 起）或文件不在的段（0.18.8 起）时不收新行。0.18.7 上这条拒绝
//! 来得太晚: 写路径先写 WAL、后写段存储, 段存储那一步才拒绝 —— 语句报了错, WAL 记录已经在
//! 日志里:
//!
//!     INSERT INTO t VALUES (2000, 1, 1, 1)   →  Err（表不收新行）, 不关库退出
//!     重新打开: COUNT(*) 多了一行, id = 2000 在表里
//!
//! 这正是那条拒绝要防的事 —— 文件修好放回去, 原来那一行被顶掉。同一次被拒绝的 INSERT 还把
//! 主键预留在缓存里: 同一个主键再插一次, 报的是 "Duplicate primary key", 不是真实的原因。
//!
//! 这里用打不开的段复现（0.18.7 上就有这条拒绝）; 文件不在的段是同一条路。
//! 每一条都先在未修改的 0.18.7 上复现。

use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const CREATE: &str = "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT)";

fn scalar(db: &Database, sql: &str) -> i64 {
    let rows = db.query(sql).unwrap();
    match &rows[0][0] {
        Value::Integer(i) => *i,
        other => panic!("{sql}: {other:?}"),
    }
}

fn ids_of(db: &Database, sql: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = db
        .query(sql)
        .unwrap()
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{sql}: {other:?}"),
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// `t (id INT PRIMARY KEY, a INT, b INT, c INT)`, 两段: 底段第 0..300 行, 尾段第 300..310
/// 行; a = 10000 + id。底段的页脚弄坏 —— 打开它的那一方按"打不开的段"处理。
fn table_with_a_damaged_base(root: &Path) -> (PathBuf, Vec<u8>) {
    let db = Database::create(root).unwrap();
    db.execute(CREATE).unwrap();
    for range in [0..300, 300..310] {
        for id in range {
            db.execute(&format!(
                "INSERT INTO t VALUES ({id}, {}, {}, {})",
                10000 + id,
                20000 + id,
                30000 + id
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
    }
    db.close().unwrap();
    let path = root.join("columnar_ms").join("t").join("0000000001.sst");
    let original = std::fs::read(&path).unwrap();
    let mut broken = original.clone();
    let at = broken.len() - 20 + 8;
    broken[at..at + 8].copy_from_slice(&(original.len() as u64 * 4).to_le_bytes());
    std::fs::write(&path, &broken).unwrap();
    (path, original)
}

const TAIL_ROWS: [i64; 10] = [300, 301, 302, 303, 304, 305, 306, 307, 308, 309];

/// 打开之后表里只有尾段: 10 行, 一个新行也没有, 第 305 行还是原样。
fn assert_nothing_was_written(db: &Database) {
    assert_eq!(scalar(db, "SELECT COUNT(*) FROM t"), 10);
    assert_eq!(ids_of(db, "SELECT id FROM t"), TAIL_ROWS.to_vec());
    assert_eq!(scalar(db, "SELECT a FROM t WHERE id = 305"), 10305);
    for id in [2000, 2001, 2002, 2003] {
        assert_eq!(
            ids_of(db, &format!("SELECT id FROM t WHERE id = {id}")),
            Vec::<i64>::new(),
            "row {id} came back"
        );
    }
}

/// 子进程入口（`MOTEDB_REFUSED_CHILD_DIR`）: 在这张表上做一次被拒绝的写, 不关库就退出。
#[test]
fn refused_write_child_mode() {
    let Ok(dir) = std::env::var("MOTEDB_REFUSED_CHILD_DIR") else {
        return; // normal suite run — not a child invocation
    };
    let root = PathBuf::from(dir);
    let mode = std::env::var("MOTEDB_REFUSED_CHILD_MODE").unwrap();
    let db = Database::open(&root).unwrap();
    let err = |r: motedb::Result<motedb::StreamingQueryResult>| match r {
        Err(e) => e.to_string(),
        Ok(_) => panic!("{mode}: the write was accepted"),
    };
    match mode.as_str() {
        "single" => eprintln!(
            "CHILD {}",
            err(db.execute("INSERT INTO t VALUES (2000, 1, 1, 1)"))
        ),
        "batch" => eprintln!(
            "CHILD {}",
            err(db.execute("INSERT INTO t VALUES (2001, 1, 1, 1), (2002, 1, 1, 1)"))
        ),
        "update" => eprintln!(
            "CHILD {}",
            err(db.execute("UPDATE t SET a = 1 WHERE id = 305"))
        ),
        "delete" => eprintln!("CHILD {}", err(db.execute("DELETE FROM t WHERE id = 305"))),
        "txn" => {
            // 0.18.8: 事务里的那条语句自己就被拒绝, 事务还在。0.18.7: 语句只是进了写集,
            // 拒绝发生在提交的时候 —— 两条路留下的都不该有那一行。
            db.execute("BEGIN").unwrap();
            let said = match db.execute("INSERT INTO t VALUES (2003, 1, 1, 1)") {
                Err(e) => e.to_string(),
                Ok(_) => err(db.execute("COMMIT")),
            };
            eprintln!("CHILD {said}");
        }
        // 事务里的 UPDATE / DELETE 只进缓冲区, 拒绝只能在提交的时候。
        "txn_update" | "txn_delete" => {
            db.execute("BEGIN").unwrap();
            let sql = if mode == "txn_update" {
                "UPDATE t SET a = 1 WHERE id = 305"
            } else {
                "DELETE FROM t WHERE id = 305"
            };
            eprintln!("CHILD statement {sql}");
            db.execute(sql).unwrap();
            eprintln!("CHILD commit {}", err(db.execute("COMMIT")));
        }
        other => panic!("unknown child mode `{other}`"),
    }
    // No close: what a crash leaves behind is the WAL.
    std::process::exit(0);
}

fn run_child(root: &Path, mode: &str) -> String {
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("refused_write_child_mode")
        .arg("--exact")
        .arg("--nocapture")
        .env("MOTEDB_REFUSED_CHILD_DIR", root)
        .env("MOTEDB_REFUSED_CHILD_MODE", mode)
        .output()
        .unwrap();
    assert!(out.status.success(), "child mode `{mode}` failed");
    String::from_utf8_lossy(&out.stderr)
        .lines()
        .filter(|l| l.starts_with("CHILD "))
        .map(|l| l.trim_start_matches("CHILD ").to_string())
        .collect::<Vec<_>>()
        .join(" / ")
}

fn assert_a_refused_write_leaves_nothing(mode: &str) {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    table_with_a_damaged_base(root);
    let said = run_child(root, mode);
    assert!(said.contains("cannot be opened"), "{mode}: {said}");

    let db = Database::open(root).unwrap();
    assert_nothing_was_written(&db);
    db.close().unwrap();
}

macro_rules! refused_write_tests {
    ($($name:ident => $mode:literal),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                assert_a_refused_write_leaves_nothing($mode);
            }
        )*
    };
}

refused_write_tests! {
    a_refused_single_row_insert_does_not_come_back_after_a_crash => "single",
    a_refused_multi_row_insert_does_not_come_back_after_a_crash => "batch",
    a_refused_update_does_not_come_back_after_a_crash => "update",
    a_refused_delete_does_not_come_back_after_a_crash => "delete",
    a_refused_transaction_does_not_come_back_after_a_crash => "txn",
    a_refused_update_inside_a_transaction_does_not_come_back_after_a_crash => "txn_update",
    a_refused_delete_inside_a_transaction_does_not_come_back_after_a_crash => "txn_delete",
}

/// 被拒绝的 INSERT 不把它的主键留下来: 同一个主键再插一次, 报的还是表的原因。
#[test]
fn a_refused_insert_does_not_keep_its_key_reserved() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let (path, original) = table_with_a_damaged_base(root);
    let db = Database::open(root).unwrap();
    for _ in 0..3 {
        let err = match db.execute("INSERT INTO t VALUES (2000, 1, 1, 1)") {
            Err(e) => e.to_string(),
            Ok(_) => panic!("INSERT into a table with a segment that cannot be opened"),
        };
        assert!(err.contains("cannot be opened"), "{err}");
        assert!(!err.contains("Duplicate primary key"), "{err}");
    }
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 10);
    db.close().unwrap();

    // 修好放回去之后这个主键当然可以插。
    std::fs::write(&path, &original).unwrap();
    let db = Database::open(root).unwrap();
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1)").unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 311);
    db.close().unwrap();
}
