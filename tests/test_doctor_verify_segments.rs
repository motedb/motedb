//! `doctor_with_options(DoctorOptions { verify_segment_files: true })`（0.18.8 新加, 所以这个
//! 文件在 0.18.7 上编不过）: 把每个段文件逐块对一遍校验和 —— 读路径是读到哪一块核对到哪一块,
//! 这里一次把整个文件核完。核对出来的与读出来的同样处理; 0.18.8 之前写的文件没有校验和,
//! 报为未核对。

use motedb::database::doctor::{DoctorOptions, DoctorReport, DoctorStatus};
use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

#[path = "common/mod.rs"]
mod common;

const HEADER_SIZE: usize = 144;
const ENTRY_SIZE: usize = 16;

type Files = Vec<(PathBuf, Vec<u8>)>;

const VERIFY: DoctorOptions = DoctorOptions {
    verify_segment_files: true,
};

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

fn entry_of(bytes: &[u8], col: usize) -> (usize, usize) {
    let at = HEADER_SIZE + col * ENTRY_SIZE;
    let offset = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()) as usize;
    let size = u64::from_le_bytes(bytes[at + 8..at + 16].try_into().unwrap()) as usize;
    (offset, size)
}

fn name(path: &Path) -> String {
    path.file_name().unwrap().to_str().unwrap().to_string()
}

fn value_of(id: i64) -> String {
    format!("row-{id:04}-{}", "x".repeat((id % 7) as usize))
}

/// 同样的表, 40 万行: 一段, 文件超过 8 MiB —— 按需读块的段（开库时不整文件核对）。
fn large_table(root: &Path) -> Files {
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, s TEXT, n INT)")
        .unwrap();
    let mut id = 0i64;
    while id < 400_000 {
        let mut sql = String::from("INSERT INTO t VALUES ");
        for i in 0..2000 {
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({}, '{}', {})", id + i, value_of(id + i), id + i));
        }
        db.execute(&sql).unwrap();
        id += 2000;
    }
    db.checkpoint().unwrap();
    db.close().unwrap();
    let files = segment_files(root, "t");
    assert_eq!(files.len(), 1, "precondition: one segment");
    assert!(
        files[0].1.len() > 8 * 1024 * 1024,
        "precondition: a lazily loaded file, {} bytes",
        files[0].1.len()
    );
    files
}

/// `t (id INT PRIMARY KEY, s TEXT, n INT)`, 300 行, 一段; 另一张健康的表 `h`。
fn tables(root: &Path) -> Files {
    let db = Database::create(root).unwrap();
    for table in ["t", "h"] {
        db.execute(&format!(
            "CREATE TABLE {table} (id INT PRIMARY KEY, s TEXT, n INT)"
        ))
        .unwrap();
        for id in 0..300 {
            db.execute(&format!(
                "INSERT INTO {table} VALUES ({id}, '{}', {id})",
                value_of(id)
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
    }
    db.close().unwrap();
    let files = segment_files(root, "t");
    assert_eq!(files.len(), 1);
    files
}

fn check<'a>(report: &'a DoctorReport, name: &str) -> &'a motedb::database::doctor::DoctorCheck {
    report
        .checks
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("doctor has no check {name}: {:?}", report.checks))
}

/// 健康的库: 两个表都核过, PASS; 不带选项的 `doctor()` 没有这一项（它不读整个文件）。
#[test]
fn a_healthy_database_passes_block_by_block() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    tables(root);
    let db = Database::open(root).unwrap();
    assert!(db
        .doctor()
        .checks
        .iter()
        .all(|c| c.name != "table.t.checksums"));
    let report = db.doctor_with_options(&VERIFY);
    for table in ["t", "h"] {
        let c = check(&report, &format!("table.{table}.checksums"));
        assert_eq!(c.status, DoctorStatus::Pass, "{}", c.detail);
        assert!(
            c.detail
                .starts_with("1 segment file(s) checked block by block"),
            "{}",
            c.detail
        );
    }
    assert_eq!(report.worst(), DoctorStatus::Pass);
    db.close().unwrap();
}

/// 还没有人读到的坏块: `doctor()` 不知道, 逐块核对知道 —— 之后与读出来的一样处理（表不收
/// 新行, `table.t.segments` 报 FAIL, 说出是哪一块）。
#[test]
fn a_bad_block_nobody_read_yet_is_found_and_handled() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = tables(root);
    let (path, original) = &files[0];
    // 整数列 `n` 的最后一个值。
    let (offset, size) = entry_of(original, 2);
    let at = offset + size - 3;
    let mut damaged = original.clone();
    damaged[at] ^= 0x40;
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    let report = db.doctor_with_options(&VERIFY);
    let c = check(&report, "table.t.checksums");
    assert_eq!(c.status, DoctorStatus::Fail, "{}", c.detail);
    assert!(
        c.detail.contains(&name(path)) && c.detail.contains("not what was written"),
        "{}",
        c.detail
    );
    // 健康的表照常。
    assert_eq!(
        check(&report, "table.h.checksums").status,
        DoctorStatus::Pass
    );
    assert!(
        c.detail.contains("block") && c.detail.contains("not what was written"),
        "{}",
        c.detail
    );
    let segments = check(&report, "table.t.segments");
    assert_eq!(segments.status, DoctorStatus::Fail, "{}", segments.detail);
    assert!(segments.detail.contains(&name(path)), "{}", segments.detail);
    let err = match db.execute("INSERT INTO t VALUES (900000, 'x', 1)") {
        Ok(_) => panic!("INSERT went into the table"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains(&name(path)), "{err}");
    assert_eq!(
        std::fs::read(path).unwrap(),
        damaged,
        "the file was touched"
    );

    // 修好放回去: 核对通过。
    db.close().unwrap();
    std::fs::write(path, original).unwrap();
    let report = Database::open(root).unwrap().doctor_with_options(&VERIFY);
    assert_eq!(report.worst(), DoctorStatus::Pass, "{:?}", report.checks);
}

/// 0.18.8 之前写的文件没有校验和: 报 WARN、数出来; 不影响别项。
#[test]
fn files_written_before_checksums_are_reported_as_unchecked() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = tables(root);
    let (path, _) = &files[0];
    let without = common::as_written_before_checksums(std::fs::read(path).unwrap());
    std::fs::write(path, &without).unwrap();
    let db = Database::open(root).unwrap();
    let report = db.doctor_with_options(&VERIFY);
    let c = check(&report, "table.t.checksums");
    assert_eq!(c.status, DoctorStatus::Warn, "{}", c.detail);
    assert!(
        c.detail.contains("written before 0.18.8") && c.detail.contains(&name(path)),
        "{}",
        c.detail
    );
    assert_eq!(
        check(&report, "table.h.checksums").status,
        DoctorStatus::Pass
    );
    // 照常读写。
    db.execute("INSERT INTO t VALUES (300, 'after', 300)")
        .unwrap();
    let rows = db.query("SELECT s FROM t WHERE id = 150").unwrap();
    assert!(matches!(&rows[0][0], Value::Text(s) if s.as_str() == value_of(150)));
    db.close().unwrap();
}

/// 大文件是按需读块的: 开库只核了头部、列索引……, 没有人读到过的块 `doctor()` 不知道; 逐块
/// 核对知道 —— 与读出来的一样处理（表不收新行, `table.t.segments` 报 FAIL）。
#[test]
fn a_bad_block_in_a_lazily_read_file_is_found_by_the_full_check() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = large_table(root);
    let (path, original) = &files[0];
    // 文本列的末尾: 开库碰不到, 点读前几行也碰不到。
    let (offset, size) = entry_of(original, 1);
    let at = offset + size - 5;
    let mut damaged = original.clone();
    damaged[at] ^= 0x40;
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE id < 100"),
        100,
        "the rows before the bad block read as before"
    );
    assert!(
        db.doctor()
            .checks
            .iter()
            .all(|c| c.name != "table.t.segments"),
        "no read met the bad block, so `doctor()` knows nothing"
    );
    let report = db.doctor_with_options(&VERIFY);
    let c = check(&report, "table.t.checksums");
    assert_eq!(c.status, DoctorStatus::Fail, "{}", c.detail);
    assert!(
        c.detail.contains(&name(path)) && c.detail.contains("block"),
        "{}",
        c.detail
    );
    let segments = check(&report, "table.t.segments");
    assert_eq!(segments.status, DoctorStatus::Fail, "{}", segments.detail);
    assert!(
        segments.detail.contains(&name(path)) && segments.detail.contains("a read found"),
        "{}",
        segments.detail
    );
    let err = match db.execute("INSERT INTO t VALUES (900000, 'x', 1)") {
        Ok(_) => panic!("INSERT went into the table"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains(&name(path)), "{err}");
    assert_eq!(
        std::fs::read(path).unwrap(),
        damaged,
        "the file was touched"
    );

    // 修好放回去: 核对通过。
    db.close().unwrap();
    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    let report = db.doctor_with_options(&VERIFY);
    assert_eq!(report.worst(), DoctorStatus::Pass, "{:?}", report.checks);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE n = id"), 400_000);
    db.close().unwrap();
}

fn scalar(db: &Database, sql: &str) -> i64 {
    let rows = db.query(sql).unwrap();
    assert_eq!(rows.len(), 1, "{sql}");
    match &rows[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{sql}: {other:?}"),
    }
}
