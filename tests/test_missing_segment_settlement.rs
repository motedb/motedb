//! "文件不在的段"的了结方式。
//!
//! 清单里有、文件不在的段, 0.18.7 只能如实报告: 每次打开一条警告, `doctor()` 一直是 FAIL,
//! 共享只读打开一直拒绝 —— 除了重建这张表, 没有办法让这一项消失。现在有一条语句:
//!
//!     ALTER TABLE t FORGET MISSING SEGMENTS
//!
//! 它只改清单（和内存里的记录）, 不删、不改任何文件: 那些段从此算丢了, 它们的行不再是这张表的。
//! 之后 `doctor()` 不再报它们, 共享只读打开照常, 表照常读写; 表上的索引从剩下的行重建 ——
//! 丢掉的行在索引里的条目不再回答。打不开但文件还在的段不归它管（修好放回去, 或者先删掉
//! 文件再了结）。了结之后放回来的旧文件不会被领养。
//!
//! 没有了结之前表不收新行 —— 与"文件在但打不开"一样: 丢失的行里可能有同样的主键, 新行
//! 写进去、文件再放回来, 原来那一行就被顶掉; 索引里那些行的条目也还在。
//!
//! 这里每一条都先在未修改的 0.18.7 上复现。

use motedb::database::doctor::{DoctorCheck, DoctorReport, DoctorStatus};
use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

type Files = Vec<(PathBuf, Vec<u8>)>;

/// 表的段文件, 按路径排序。
fn segment_files(root: &Path, table: &str) -> Files {
    let dir = root.join("columnar_ms").join(table);
    let mut paths: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "sst"))
        .collect();
    paths.sort();
    paths
        .iter()
        .map(|p| (p.clone(), std::fs::read(p).unwrap()))
        .collect()
}

fn scalar(db: &Database, sql: &str) -> i64 {
    let rows = db.query(sql).unwrap();
    match &rows[0][0] {
        Value::Integer(i) => *i,
        other => panic!("{sql}: {other:?}"),
    }
}

fn cell(db: &Database, sql: &str) -> Value {
    let rows = db.query(sql).unwrap();
    assert_eq!(rows.len(), 1, "{sql}: {} rows", rows.len());
    rows[0][0].clone()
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

/// `doctor()` 里名字是 `name` 的那一项。
fn check_of<'a>(report: &'a DoctorReport, name: &str) -> Option<&'a DoctorCheck> {
    report.checks.iter().find(|c| c.name == name)
}

/// 同上, 并且是 FAIL。
fn failed_check(db: &Database, name: &str) -> DoctorCheck {
    let report = db.doctor();
    let check = check_of(&report, name)
        .unwrap_or_else(|| panic!("doctor does not report `{name}`: {:?}", report.checks));
    assert_eq!(check.status, DoctorStatus::Fail, "{}", check.detail);
    check.clone()
}

fn assert_no_segment_check(db: &Database) {
    let report = db.doctor();
    assert!(
        check_of(&report, "table.t.segments").is_none(),
        "doctor still reports table.t.segments: {:?}",
        check_of(&report, "table.t.segments").map(|c| &c.detail)
    );
}

const FORGET: &str = "ALTER TABLE t FORGET MISSING SEGMENTS";

/// `t (id INT PRIMARY KEY, a INT, b INT, c INT, s TEXT)` 两段: 底段是第 0..300 行, 尾段是第
/// 300..310 行; a = 10000 + id, b = 20000 + id, c = 30000 + id, s = 's<id>'。
fn two_segment_table(root: &Path) -> Files {
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT, s TEXT)")
        .unwrap();
    for range in [0..300, 300..310] {
        for id in range {
            db.execute(&format!(
                "INSERT INTO t VALUES ({id}, {}, {}, {}, 's{id}')",
                10000 + id,
                20000 + id,
                30000 + id
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
    }
    db.close().unwrap();
    let files = segment_files(root, "t");
    assert_eq!(
        files.len(),
        2,
        "precondition: two segments; got {:?}",
        files
            .iter()
            .map(|(p, _)| p.file_name().unwrap().to_string_lossy())
            .collect::<Vec<_>>()
    );
    files
}

/// 同上, 丢了尾段的文件之后重开。
fn table_without_its_tail(root: &Path) -> (Database, Vec<u8>) {
    let files = two_segment_table(root);
    let (tail_path, tail) = files[1].clone();
    std::fs::remove_file(&tail_path).unwrap();
    (Database::open(root).unwrap(), tail)
}

/// 页脚说行号表在文件外面 —— 打开它的那一方按"打不开的段"处理。
fn break_footer(bytes: &[u8]) -> Vec<u8> {
    let mut patched = bytes.to_vec();
    let at = patched.len() - 20 + 8;
    patched[at..at + 8].copy_from_slice(&(bytes.len() as u64 * 4).to_le_bytes());
    patched
}

fn forget(db: &Database) -> Result<motedb::StreamingQueryResult, motedb::MoteDBError> {
    db.execute(FORGET)
}

/// 语句说了什么。
fn said(result: motedb::StreamingQueryResult) -> String {
    match result {
        motedb::StreamingQueryResult::Definition { message } => message,
        _ => panic!("expected a definition result"),
    }
}

/// 了结之后: `doctor()` 不再报, 共享只读打开照常, 表照常读写; 留下的那个文件一个字节不动。
///
/// 0.18.7 上这条语句解析不了（"Expected ADD, DROP, RENAME, or AUTO_INCREMENT"）。
#[test]
fn a_forgotten_missing_segment_ends_the_report_and_the_table_is_whole_again() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = two_segment_table(root);
    let (kept_path, kept_original) = files[0].clone();
    let (lost_path, _lost_original) = files[1].clone();
    std::fs::remove_file(&lost_path).unwrap();

    let db = Database::open(root).unwrap();
    let report = db.doctor();
    let check = check_of(&report, "table.t.segments").expect("doctor reports the missing file");
    assert_eq!(check.status, DoctorStatus::Fail);
    assert!(
        check.detail.contains("0000000002.sst") && check.detail.contains("missing"),
        "{}",
        check.detail
    );
    assert!(
        check.detail.contains("FORGET MISSING SEGMENTS"),
        "the report says how to settle it: {}",
        check.detail
    );
    // 0.18.7 把同一个文件列了两遍（打开时恢复跑两次, 每次记一笔）。
    assert_eq!(
        check.detail.matches("0000000002.sst").count(),
        1,
        "{}",
        check.detail
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);

    let message = said(forget(&db).unwrap());
    assert!(
        message.contains("1 segment given up (0000000002.sst)"),
        "{message}"
    );
    assert!(!message.contains("close and open"), "{message}");
    assert_no_segment_check(&db);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    assert_no_segment_check(&db);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    assert_eq!(scalar(&db, "SELECT c FROM t WHERE id = 3"), 30003);
    assert_eq!(scalar(&db, "SELECT a FROM t WHERE id = 2000"), 1);
    db.close().unwrap();

    let reader = Database::open_shared_readonly(root).unwrap();
    assert_eq!(scalar(&reader, "SELECT COUNT(*) FROM t"), 301);
    reader.close().unwrap();

    assert_eq!(std::fs::read(&kept_path).unwrap(), kept_original);
    // 新的一段不拿给掉了的那一段的号。
    let names: Vec<String> = segment_files(root, "t")
        .iter()
        .map(|(p, _)| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["0000000001.sst", "0000000003.sst"], "{names:?}");
}

/// 了结之后把文件放回来: 它不会被领养成段 —— 那些行已经算丢了, 之后写进来的行可能在用
/// 同样的主键。
#[test]
fn a_segment_file_put_back_after_it_was_forgotten_is_not_adopted() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = two_segment_table(root);
    let (lost_path, lost_original) = files[1].clone();
    std::fs::remove_file(&lost_path).unwrap();

    let db = Database::open(root).unwrap();
    forget(&db).unwrap();
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .unwrap();
    db.close().unwrap();

    std::fs::write(&lost_path, &lost_original).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t"),
        301,
        "the forgotten rows came back"
    );
    assert_eq!(scalar(&db, "SELECT MAX(id) FROM t"), 2000);
    assert_no_segment_check(&db);
    // 报告里说它在那儿、不是表的一部分; 文件原样留着（没人安排删它）。
    let report = db.doctor();
    let check = check_of(&report, "table.t.given_up").expect("doctor reports the file");
    assert_eq!(check.status, DoctorStatus::Warn);
    assert!(check.detail.contains("0000000002.sst"), "{}", check.detail);
    db.checkpoint().unwrap();
    db.close().unwrap();
    assert_eq!(std::fs::read(&lost_path).unwrap(), lost_original);

    let reader = Database::open_shared_readonly(root).unwrap();
    assert_eq!(scalar(&reader, "SELECT COUNT(*) FROM t"), 301);
    reader.close().unwrap();
}

/// 表里同时有打不开的段和文件不在的段: 语句只了结后者。前者还在报告里, 表照旧不收新行;
/// 修好放回去之后一切照常 —— 不需要再处理后者。
#[test]
fn forgetting_leaves_a_segment_that_cannot_be_opened_alone() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = two_segment_table(root);
    let (damaged_path, damaged_original) = files[0].clone();
    let (lost_path, _) = files[1].clone();
    let damaged = break_footer(&damaged_original);
    std::fs::write(&damaged_path, &damaged).unwrap();
    std::fs::remove_file(&lost_path).unwrap();

    let db = Database::open(root).unwrap();
    let report = db.doctor();
    let check = check_of(&report, "table.t.segments").expect("doctor reports both");
    assert!(
        check.detail.contains("0000000001.sst") && check.detail.contains("0000000002.sst"),
        "{}",
        check.detail
    );

    forget(&db).unwrap();
    let report = db.doctor();
    let check =
        check_of(&report, "table.t.segments").expect("doctor still reports the damaged one");
    assert!(
        check.detail.contains("0000000001.sst") && !check.detail.contains("0000000002.sst"),
        "{}",
        check.detail
    );
    let err = match db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("INSERT went into a table with a segment that cannot be opened"),
    };
    assert!(err.contains("cannot be opened"), "{err}");
    db.close().unwrap();

    std::fs::write(&damaged_path, &damaged_original).unwrap();
    let db = Database::open(root).unwrap();
    assert_no_segment_check(&db);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    db.close().unwrap();
}

/// 表里没有文件不在的段: 语句什么也不做, 什么也不动。可以放心重复执行。
#[test]
fn forgetting_a_table_with_no_missing_segment_changes_nothing() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = two_segment_table(root);

    let db = Database::open(root).unwrap();
    for _ in 0..2 {
        let message = said(forget(&db).unwrap());
        assert!(message.contains("nothing to forget"), "{message}");
    }
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 310);
    assert_no_segment_check(&db);
    db.close().unwrap();

    for (path, original) in &files {
        assert_eq!(&std::fs::read(path).unwrap(), original);
    }
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 310);
    assert_no_segment_check(&db);
    db.close().unwrap();
}

/// 表不存在是错误; 与其它 ALTER TABLE 一样, 不能在事务里跑。
#[test]
fn forgetting_names_a_table_and_runs_outside_transactions() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    two_segment_table(root);
    let db = Database::open(root).unwrap();

    let err = match db.execute("ALTER TABLE nope FORGET MISSING SEGMENTS") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("ALTER TABLE on a table that does not exist succeeded"),
    };
    assert!(err.contains("nope"), "{err}");

    db.execute("BEGIN").unwrap();
    let err = match forget(&db) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("ALTER TABLE ran inside a transaction"),
    };
    assert!(err.contains("transaction"), "{err}");
    db.execute("ROLLBACK").unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 310);
    db.close().unwrap();
}

/// 没有了结之前表不收新行: 丢失的行里可能有同样的主键。0.18.7 上这样的 INSERT 被接受。
#[test]
fn a_table_with_a_missing_segment_takes_no_new_rows_until_it_is_settled() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let (db, tail) = table_without_its_tail(root);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    let err = match db.execute("INSERT INTO t VALUES (305, 1, 1, 1, 'x')") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("INSERT of a key that lives in the missing segment was accepted"),
    };
    for part in ["0000000002.sst", "FORGET MISSING SEGMENTS"] {
        assert!(err.contains(part), "{part}: {err}");
    }
    // 别的写、建索引、VACUUM 一样。
    for (what, sql) in [
        ("UPDATE", "UPDATE t SET a = 1 WHERE id = 3"),
        ("DELETE", "DELETE FROM t WHERE id = 3"),
        ("CREATE INDEX", "CREATE INDEX t_b ON t(b)"),
        ("VACUUM", "VACUUM"),
    ] {
        let err = match db.execute(sql) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("{what} ran on a table with a missing segment"),
        };
        for part in ["0000000002.sst", "FORGET MISSING SEGMENTS"] {
            assert!(err.contains(part), "{what}: {part}: {err}");
        }
    }
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);

    db.close().unwrap();
    // 共享只读打开也说得出路。
    let err = match Database::open_shared_readonly(root) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("shared read-only open of a database with a missing segment"),
    };
    assert!(err.contains("0000000002.sst"), "{err}");
    assert!(err.contains("FORGET MISSING SEGMENTS"), "{err}");

    // 另一条出路: 把文件放回去。
    let tail_path = root.join("columnar_ms").join("t").join("0000000002.sst");
    std::fs::write(&tail_path, &tail).unwrap();
    let db = Database::open(root).unwrap();
    assert_no_segment_check(&db);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 310);
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 311);
    db.close().unwrap();
}

/// `t` 一段: 第 0..40 行（列同上）。
fn one_segment_table(root: &Path) -> Files {
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT, s TEXT)")
        .unwrap();
    for id in 0..40 {
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, {}, {}, {}, 's{id}')",
            10000 + id,
            20000 + id,
            30000 + id
        ))
        .unwrap();
    }
    db.checkpoint().unwrap();
    db.close().unwrap();
    let files = segment_files(root, "t");
    assert_eq!(
        files.len(),
        1,
        "precondition: one segment; got {:?}",
        files
            .iter()
            .map(|(p, _)| p.file_name().unwrap().to_string_lossy())
            .collect::<Vec<_>>()
    );
    files
}

/// `ADD COLUMN … DEFAULT` 把老的段重写成新的宽度, 顺手把默认值补进老的行 —— 文件不在的那
/// 一段补不到。此前这句话是那一次合并说的: 表里还有别的段, 它报错; 一段都没加载（唯一的
/// 那一段文件不在）就没有合并, 0.18.7 上语句成功, 文件放回来之后那些行的新列是 `NULL` ——
/// `NOT NULL DEFAULT 7` 的列里。现在加列之前先问, 两种情况都拒绝、说的是同一句话, 登记项
/// 不动; 了结之后加列, 或者把文件放回去之后加列, 老的行拿到默认值。
#[test]
fn add_column_is_refused_while_a_segment_is_missing_whether_or_not_another_one_is_loaded() {
    const ADD: &str = "ALTER TABLE t ADD COLUMN d INT NOT NULL DEFAULT 7";

    fn refused(db: &Database, segment: &str) {
        let err = match db.execute(ADD) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("ADD COLUMN ran on a table with a missing segment ({segment})"),
        };
        for part in [segment, "ADD COLUMN", "FORGET MISSING SEGMENTS"] {
            assert!(err.contains(part), "{part}: {err}");
        }
        assert!(
            !err.contains("the merge was stopped"),
            "said a merge was stopped: {err}"
        );
        // 登记项不动。
        assert!(
            db.query("SELECT d FROM t").is_err(),
            "the column a refused ADD COLUMN named is in the table"
        );
    }

    // 一段都没加载: 唯一的那一段文件不在。0.18.7: "ADD COLUMN ran on a table with a
    // missing segment (0000000001.sst)"。
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = one_segment_table(root);
    let (path, bytes) = files[0].clone();
    std::fs::remove_file(&path).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 0);
    refused(&db, "0000000001.sst");
    // 另一条出路: 把文件放回去、重开 —— 那一列不在; 这时加列, 老的行拿到默认值。
    db.close().unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let db = Database::open(root).unwrap();
    assert_no_segment_check(&db);
    assert!(db.query("SELECT d FROM t").is_err());
    db.execute(ADD).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 40);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE d = 7"), 40);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE d IS NULL"), 0);
    db.close().unwrap();

    // 了结之后加列: 表是空的, 新行带着那一列写得进去。
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = one_segment_table(root);
    std::fs::remove_file(&files[0].0).unwrap();
    let db = Database::open(root).unwrap();
    refused(&db, "0000000001.sst");
    forget(&db).unwrap();
    db.execute(ADD).unwrap();
    db.execute("INSERT INTO t VALUES (0, 1, 1, 1, 'x', 9)")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT d FROM t WHERE id = 0"), 9);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1);
    db.close().unwrap();

    // 表里还有别的段: 0.18.7 起就拒绝（那一次合并说的）, 现在是同一句话。
    let dir = TempDir::new().unwrap();
    let (db, _tail) = table_without_its_tail(dir.path());
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    refused(&db, "0000000002.sst");
    db.close().unwrap();
}

/// 被拒绝的那一次 INSERT 不把它的主键留下来: 了结之后同一个主键写得进去。
#[test]
fn after_a_refused_insert_the_key_is_free_once_the_segment_is_given_up() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let (db, _tail) = table_without_its_tail(root);
    let err = match db.execute("INSERT INTO t VALUES (305, 1, 1, 1, 'x')") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("INSERT into a table with a missing segment was accepted"),
    };
    assert!(err.contains("0000000002.sst"), "{err}");
    forget(&db).unwrap();
    db.execute("INSERT INTO t VALUES (305, 1, 1, 1, 'x')")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    assert_eq!(scalar(&db, "SELECT a FROM t WHERE id = 305"), 1);
    db.close().unwrap();
}

/// 了结之后再写进来一行、checkpoint: 新的一段不拿给掉了的那一段的号; 关库重开之后一切照旧。
#[test]
fn a_segment_written_after_forgetting_does_not_take_the_given_up_id() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let (db, _tail) = table_without_its_tail(root);
    forget(&db).unwrap();
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .unwrap();
    db.checkpoint().unwrap();
    db.close().unwrap();

    let names: Vec<String> = segment_files(root, "t")
        .iter()
        .map(|(p, _)| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["0000000001.sst", "0000000003.sst"], "{names:?}");

    let db = Database::open(root).unwrap();
    assert_no_segment_check(&db);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    assert_eq!(scalar(&db, "SELECT a FROM t WHERE id = 2000"), 1);
    db.close().unwrap();
}

/// 文件在库开着的时候放回来: 没有加载（这一段对这个进程还是"文件不在"）, 也不给了结。语句把
/// 这件事说出来 —— 关库重开才加载; 重开之后什么也不用做了结。
#[test]
fn a_file_that_comes_back_while_the_database_is_open_is_loaded_at_the_next_open() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let (db, tail) = table_without_its_tail(root);
    std::fs::write(
        root.join("columnar_ms").join("t").join("0000000002.sst"),
        &tail,
    )
    .unwrap();

    let message = said(forget(&db).unwrap());
    assert!(message.contains("0000000002.sst"), "{message}");
    assert!(message.contains("close and open the database"), "{message}");
    assert!(!message.contains("given up"), "{message}");
    // 还没有加载: 报告照旧, 表照旧不收新行。
    let check = failed_check(&db, "table.t.segments");
    assert!(check.detail.contains("0000000002.sst"), "{}", check.detail);
    assert!(db
        .execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .is_err());
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    db.close().unwrap();

    // 重开: 文件在, 段加载, 表完整 —— 没有什么被了结。
    let db = Database::open(root).unwrap();
    assert_no_segment_check(&db);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 310);
    assert_eq!(scalar(&db, "SELECT a FROM t WHERE id = 305"), 10305);
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 311);
    db.close().unwrap();
}

/// 打不开但文件还在的段不归这条语句管 —— 报错里说的是两步: 先把文件删掉, 重开它就是"文件不在
/// 的段"了, 这才了结。
#[test]
fn a_damaged_segment_is_given_up_once_its_file_is_removed() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = two_segment_table(root);
    let broken = break_footer(&files[1].1);
    std::fs::write(&files[1].0, &broken).unwrap();

    let db = Database::open(root).unwrap();
    let err = match db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("INSERT into a table with a segment that cannot be opened"),
    };
    assert!(
        err.contains("0000000002.sst") && err.contains("cannot be opened"),
        "{err}"
    );
    assert!(
        err.contains("removed and given up with ALTER TABLE t FORGET MISSING SEGMENTS"),
        "{err}"
    );
    let check = failed_check(&db, "table.t.segments");
    assert!(
        check.detail.contains("FORGET MISSING SEGMENTS"),
        "{}",
        check.detail
    );
    // 语句不动它: 文件还是那个坏文件, 表照旧。
    let message = said(forget(&db).unwrap());
    assert!(message.contains("nothing to forget"), "{message}");
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    assert_eq!(std::fs::read(&files[1].0).unwrap(), broken);
    db.close().unwrap();

    // 文件删掉、重开: 现在它是"文件不在的段" —— 了结得了。
    std::fs::remove_file(&files[1].0).unwrap();
    let db = Database::open(root).unwrap();
    assert!(db
        .execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .is_err());
    let check = failed_check(&db, "table.t.segments");
    assert!(check.detail.contains("missing"), "{}", check.detail);
    let message = said(forget(&db).unwrap());
    assert!(
        message.contains("1 segment given up (0000000002.sst)"),
        "{message}"
    );
    assert_no_segment_check(&db);
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1, 'x')")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    assert_no_segment_check(&db);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    assert_eq!(scalar(&db, "SELECT a FROM t WHERE id = 2000"), 1);
    db.close().unwrap();
}

/// 自定义分词器的全文索引: 了结之后还是按它的分词器重建的。
#[test]
fn after_forgetting_an_ngram_text_index_is_rebuilt_in_its_own_tokenizer() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE zh (id INT PRIMARY KEY, content TEXT)")
        .unwrap();
    for id in 0..310 {
        let text = if (300..310).contains(&id) {
            format!("机器人控制{id}")
        } else {
            format!("自动驾驶感知{id}")
        };
        db.execute(&format!("INSERT INTO zh VALUES ({id}, '{text}')"))
            .unwrap();
        if id == 299 {
            db.checkpoint().unwrap();
        }
    }
    db.execute("CREATE TEXT INDEX zh_content ON zh(content) USING TOKENIZER ngram(2)")
        .unwrap();
    let match_ids = |db: &Database, term: &str| -> Vec<i64> {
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
    assert_eq!(
        match_ids(&db, "器人").len(),
        10,
        "the tail's rows, cut into bigrams"
    );
    db.close().unwrap();

    let (tail_path, _tail) = segment_files(root, "zh")[1].clone();
    std::fs::remove_file(&tail_path).unwrap();
    let db = Database::open(root).unwrap();
    db.execute("ALTER TABLE zh FORGET MISSING SEGMENTS")
        .unwrap();
    assert_eq!(match_ids(&db, "器人"), Vec::<i64>::new());
    // 同一个主键、新文本: 按二元组找得到 —— 跨在"机器人"和"视觉"之间的那一个也是。
    db.execute("INSERT INTO zh VALUES (300, '机器人视觉')")
        .unwrap();
    assert_eq!(match_ids(&db, "器人"), vec![300]);
    assert_eq!(match_ids(&db, "人视"), vec![300]);
    assert_eq!(match_ids(&db, "驾驶感知"), (0..300).collect::<Vec<_>>());
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(match_ids(&db, "人视"), vec![300]);
    db.close().unwrap();
}

/// 向量索引和空间索引: 了结之后只装着剩下的行。
#[test]
fn after_forgetting_vector_and_spatial_indexes_hold_the_rows_that_remain() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE m (id INT PRIMARY KEY, emb VECTOR(4), loc GEOMETRY)")
        .unwrap();
    for id in 0..310 {
        let (x, y, z, w) = (
            id as f64 / 10.0,
            (id + 1) as f64 / 10.0,
            (id + 2) as f64 / 10.0,
            0.0,
        );
        db.execute(&format!(
            "INSERT INTO m VALUES ({id}, '[{x}, {y}, {z}, {w}]', POINT3D({x}, {y}, {z}))"
        ))
        .unwrap();
        if id == 299 {
            db.checkpoint().unwrap();
        }
    }
    db.execute("CREATE VECTOR INDEX m_emb ON m(emb)").unwrap();
    db.execute("CREATE SPATIAL INDEX m_loc ON m(loc)").unwrap();
    db.wait_for_indexes_ready();
    let vectors = |db: &Database| db.vector_index_stats("m_emb").unwrap().total_vectors;
    // Row `id` sits at (id/10, (id+1)/10, (id+2)/10): `pt` is that point.
    let pt = |id: i64| {
        (
            id as f64 / 10.0,
            (id + 1) as f64 / 10.0,
            (id + 2) as f64 / 10.0,
        )
    };
    let near = |db: &Database, p: (f64, f64, f64)| -> Vec<i64> {
        let (x, y, z) = p;
        ids_of(
            db,
            &format!("SELECT id FROM m WHERE ST_KNN_3D(loc, {x}, {y}, {z}, 1)"),
        )
    };
    assert_eq!(vectors(&db), 310);
    assert_eq!(near(&db, pt(305)), vec![305]);
    db.close().unwrap();

    let (tail_path, _tail) = segment_files(root, "m")[1].clone();
    std::fs::remove_file(&tail_path).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(vectors(&db), 310, "the index still holds the lost rows");
    // 行取不回来, 所以空间查询不回答它们 —— 但索引里还有。
    assert_eq!(near(&db, pt(305)), Vec::<i64>::new());
    assert_eq!(
        scalar(
            &db,
            "SELECT COUNT(*) FROM m WHERE ST_KNN_3D(loc, 0, 0, 0, 5000)"
        ),
        300
    );
    db.execute("ALTER TABLE m FORGET MISSING SEGMENTS").unwrap();
    db.wait_for_indexes_ready();
    assert_eq!(vectors(&db), 300);
    // 剩下的是 0..300 —— 离第 305 行原来的位置最近的是第 299 行。
    assert_eq!(near(&db, pt(305)), vec![299]);

    // 同一个主键、别的位置: 按新位置找得到, 按旧位置找不到。
    db.execute("INSERT INTO m VALUES (305, '[900, 900, 900, 0]', POINT3D(900, 900, 900))")
        .unwrap();
    db.wait_for_indexes_ready();
    assert_eq!(near(&db, (900.0, 900.0, 900.0)), vec![305]);
    // 剩下的是 0..300 —— 离第 305 行原来的位置最近的是第 299 行。
    assert_eq!(near(&db, pt(305)), vec![299]);
    let top = ids_of(
        &db,
        "SELECT id FROM m ORDER BY emb <-> '[900, 900, 900, 0]' LIMIT 1",
    );
    assert_eq!(top, vec![305]);
    db.close().unwrap();
}

/// 了结之后表上的索引只认识剩下的行: 丢掉的行在索引里的条目不再回答; 同一个主键重新写进来
/// （别的值）, 按旧值查不到它, 按新值查得到。
#[test]
fn after_forgetting_the_indexes_know_only_the_rows_that_remain() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = two_segment_table(root);
    {
        let db = Database::open(root).unwrap();
        db.execute("CREATE INDEX t_a ON t(a)").unwrap();
        db.execute("CREATE TEXT INDEX t_s ON t(s)").unwrap();
        assert_eq!(ids_of(&db, "SELECT id FROM t WHERE a = 10305"), vec![305]);
        assert_eq!(ids_of(&db, "SELECT id FROM t WHERE s = 's305'"), vec![305]);
        db.close().unwrap();
    }
    let (tail_path, _tail) = files[1].clone();
    std::fs::remove_file(&tail_path).unwrap();

    let db = Database::open(root).unwrap();
    forget(&db).unwrap();
    // 丢掉的行: 哪条索引都不再回答它。
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE a = 10305"),
        Vec::<i64>::new()
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE a >= 10300"), 0);
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s = 's305'"),
        Vec::<i64>::new()
    );
    // 同一个主键、别的值。
    db.execute("INSERT INTO t VALUES (305, 777, 1, 1, 'new')")
        .unwrap();
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE a = 10305"),
        Vec::<i64>::new()
    );
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE a = 777"), vec![305]);
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s = 's305'"),
        Vec::<i64>::new()
    );
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE s = 'new'"), vec![305]);
    // 留下的行照常。
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE a = 10003"), vec![3]);
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE s = 's3'"), vec![3]);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    db.close().unwrap();

    // 重开之后一样。
    let db = Database::open(root).unwrap();
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE a = 10305"),
        Vec::<i64>::new()
    );
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE a = 777"), vec![305]);
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s = 's305'"),
        Vec::<i64>::new()
    );
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE s = 'new'"), vec![305]);
    db.close().unwrap();
}

/// 还没有了结: 索引里丢掉的行的条目不回答 —— 不交出一个不在表里的行号, 也不把它算进数。
#[test]
fn an_index_does_not_answer_for_a_row_whose_segment_is_missing() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = two_segment_table(root);
    {
        let db = Database::open(root).unwrap();
        db.execute("CREATE INDEX t_a ON t(a)").unwrap();
        db.execute("CREATE TEXT INDEX t_s ON t(s)").unwrap();
        db.close().unwrap();
    }
    std::fs::remove_file(&files[1].0).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE a = 10305"),
        Vec::<i64>::new()
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE a = 10305"), 0);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE a >= 10300"), 0);
    assert_eq!(
        cell(&db, "SELECT MAX(a) FROM t WHERE a >= 10300"),
        Value::Null
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s = 's305'"),
        Vec::<i64>::new()
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE s = 's305'"), 0);
    // 留下的行照常。
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE a = 10003"), vec![3]);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    db.close().unwrap();
}
