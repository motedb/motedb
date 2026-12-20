//! 段文件的校验和。
//!
//! 0.18.7 及以前, 段文件里只有头部、页脚和列索引有人核对; 一列的字节改成别的、总长不变的
//! 垃圾, 读出来就是垃圾值 —— 一个字节的位翻转把一个整数变成另一个整数, 一段文本变成另一段
//! 文本, 没有任何报错。
//!
//! 现在: 每 4 KiB 一个 xxh3-64（种子是块号）, 存在行号表和页脚之间的尾表里, 头部字节 142
//! 说这个文件有尾表。
//!
//! * 不超过 8 MiB 的段打开时整个读进内存: 整个文件对一遍, 有一块不对这个段就打不开 —— 与
//!   0.18.7 里"打不开的段"同一套处理（表不收新行, 合并拒绝, `doctor()` 报 FAIL）
//! * 更大的段按需读: 读到哪一块核对到哪一块。列的字节坏了, 盖到的值读 NULL, 其余照常,
//!   表不收新行; 行号表的键坏了更糟 —— 这一段的行放不回去, 从表里摘掉, 正在读它的那条
//!   语句报错
//! * 0.18.8 之前写的文件没有尾表: 照旧读, `doctor()` 数出来; 头部说有尾表而文件对不上长度
//!   的, 或者说没有而行号表后面还有字节的, 都打不开
//!
//! 这里每一条都先在未修改的 0.18.7 上复现（只用 0.18.7 就有的 API）。

use motedb::database::doctor::{DoctorCheck, DoctorReport, DoctorStatus};
use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

#[path = "common/mod.rs"]
mod common;

const HEADER_SIZE: usize = 144;
const ENTRY_SIZE: usize = 16;
const FOOTER_SIZE: usize = 20;
const BLOCK: usize = 4096;

type Files = Vec<(PathBuf, Vec<u8>)>;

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

fn rows_of(bytes: &[u8]) -> usize {
    u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize
}

/// 行号表在文件里的位置（页脚里的那个数）。
fn row_map_offset_of(bytes: &[u8]) -> usize {
    let at = bytes.len() - FOOTER_SIZE + 8;
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()) as usize
}

/// 有校验和的字节的末尾 = 尾表的起点。
fn data_end_of(bytes: &[u8]) -> usize {
    let rows = rows_of(bytes);
    row_map_offset_of(bytes) + rows * 16 + rows.div_ceil(8)
}

fn segment_name(path: &Path) -> String {
    path.file_name().unwrap().to_str().unwrap().to_string()
}

fn value_of(id: i64) -> String {
    format!("row-{id:04}-{}", "x".repeat((id % 7) as usize))
}

/// 未压缩的文本列在文件里的布局: 偏移表和字符串字节的起点。
fn text_layout_of(bytes: &[u8], col: usize) -> (usize, usize) {
    let rows = rows_of(bytes);
    let (offset, _) = entry_of(bytes, col);
    assert_eq!(
        bytes[offset], 0,
        "precondition: an uncompressed text column"
    );
    let offsets = offset + 1 + rows.div_ceil(8);
    (offsets, offsets + (rows + 1) * 4)
}

fn offset_of(bytes: &[u8], offsets: usize, entry: usize) -> usize {
    let at = offsets + entry * 4;
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
}

fn scalar(db: &Database, sql: &str) -> i64 {
    let rows = db.query(sql).unwrap();
    match &rows[0][0] {
        Value::Integer(i) => *i,
        other => panic!("{sql}: {other:?}"),
    }
}

fn text_of(db: &Database, sql: &str) -> Option<String> {
    let rows = db.query(sql).unwrap();
    assert_eq!(rows.len(), 1, "{sql}: {} rows", rows.len());
    match &rows[0][0] {
        Value::Null => None,
        Value::Text(s) => Some(s.to_string()),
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

fn check_of<'a>(report: &'a DoctorReport, name: &str) -> &'a DoctorCheck {
    report
        .checks
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("doctor has no check {name}: {:?}", report.checks))
}

/// `table.t.segments` 这一项: 有打不开的、读出来是坏的段才是 FAIL; 健康的表没有这一项。
fn failed_segments_check(db: &Database) -> String {
    let report = db.doctor();
    let check = check_of(&report, "table.t.segments");
    assert_eq!(check.status, DoctorStatus::Fail, "{}", check.detail);
    check.detail.clone()
}

fn has_segments_check(db: &Database) -> bool {
    db.doctor()
        .checks
        .iter()
        .any(|c| c.name == "table.t.segments")
}

/// 一个打不开的段上的 UPDATE / DELETE: 要么报错说出段文件, 要么一行都没碰上（它的行没有读出来,
/// 也就改不到）。
fn refused_or_untouched(db: &Database, sql: &str, name: &str) {
    if let Err(e) = db.execute(sql) {
        assert!(e.to_string().contains(name), "{sql}: {e}");
    }
}

fn error_of<T>(result: motedb::Result<T>, what: &str) -> String {
    match result {
        Ok(_) => panic!("{what} went through"),
        Err(e) => e.to_string(),
    }
}

fn vacuum_error(db: &Database) -> String {
    error_of(db.execute("VACUUM"), "VACUUM")
}

/// `t (id INT PRIMARY KEY, s TEXT, n INT)`, `rows` 行, 一段。
fn create_text_table(db: &Database) {
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, s TEXT, n INT)")
        .unwrap();
}

fn insert_text_rows(db: &Database, from: i64, to: i64) {
    for id in from..to {
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, '{}', {id})",
            value_of(id)
        ))
        .unwrap();
    }
}

fn small_text_table(root: &Path) -> Files {
    let db = Database::create(root).unwrap();
    create_text_table(&db);
    insert_text_rows(&db, 0, 300);
    db.checkpoint().unwrap();
    db.close().unwrap();
    let files = segment_files(root, "t");
    assert_eq!(files.len(), 1, "precondition: one segment");
    assert!(files[0].1.len() < 8 * 1024 * 1024);
    files
}

/// 40 万行并成的一个大段（> 8 MiB, 按需读）, 再写 `tail` 行成一小段做尾巴。
fn large_table(root: &Path, tail: i64) -> Files {
    let db = Database::create(root).unwrap();
    create_text_table(&db);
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
    let base_rows = id;
    insert_text_rows(&db, base_rows, base_rows + tail);
    db.checkpoint().unwrap();
    db.close().unwrap();
    let files = segment_files(root, "t");
    let base = files
        .iter()
        .find(|(_, bytes)| bytes.len() > 8 * 1024 * 1024)
        .expect("precondition: a lazily loaded base segment");
    assert!(rows_of(&base.1) >= 400_000);
    files
}

/// 修好放回去: 一切照旧。
fn assert_restored(root: &Path, original: &Files, rows: i64) {
    for (path, bytes) in original {
        std::fs::write(path, bytes).unwrap();
    }
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), rows);
    assert!(!has_segments_check(&db));
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE n = id"), rows);
    db.close().unwrap();
}

fn flips(original: &[u8], at: usize) -> Vec<u8> {
    let mut damaged = original.to_vec();
    damaged[at] ^= 0x01;
    damaged
}

/// 文件格式: 每 4 KiB 一项 xxh3-64（种子是块号）, 行号表之后、页脚之前; 头部字节 142 是 1。
/// 测试自己把每一块再算一遍 —— 把格式钉住, 以后谁改了写盘端这里先叫。合并出来的段同样是
/// 这个格式。
#[test]
fn a_segment_file_carries_one_checksum_per_block() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    small_text_table(root);
    // 再写一段、合并: 新文件也带着尾表。
    let db = Database::open(root).unwrap();
    insert_text_rows(&db, 300, 310);
    db.checkpoint().unwrap();
    db.execute("VACUUM").unwrap();
    db.close().unwrap();
    let files = segment_files(root, "t");
    assert!(!files.is_empty());
    for (path, bytes) in &files {
        assert_eq!(bytes[142], 1, "{}", path.display());
        assert_eq!(bytes[143], 0);
        let data_end = data_end_of(bytes);
        let blocks = data_end.div_ceil(BLOCK);
        assert_eq!(
            bytes.len(),
            data_end + blocks * 8 + FOOTER_SIZE,
            "trailer size"
        );
        for block in 0..blocks {
            let start = block * BLOCK;
            let end = (start + BLOCK).min(data_end);
            let computed = xxhash_rust::xxh3::xxh3_64_with_seed(&bytes[start..end], block as u64);
            let at = data_end + block * 8;
            assert_eq!(
                u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()),
                computed,
                "block {block}"
            );
        }
        // 页脚还在最后 20 个字节。
        let magic = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
        assert_eq!(magic, 0x434D_5442);
    }
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 310);
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 305"),
        Some(value_of(305))
    );
    db.close().unwrap();
}

/// 小段里一个字节的位翻转: 打开的时候整文件对过, 这一段打不开 —— 与 0.18.7 里"打不开的段"
/// 同一套处理。0.18.7 上这一行的文本读出来是改过的那个字节, 什么都不报。
#[test]
fn a_flipped_byte_in_a_small_segment_keeps_it_from_opening() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = small_text_table(root);
    let (path, original) = &files[0];
    let (offsets, strings) = text_layout_of(original, 1);
    // 第 150 行的字符串的第一个字节。
    let at = strings + offset_of(original, offsets, 150);
    let damaged = flips(original, at);
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    let name = segment_name(path);
    let detail = failed_segments_check(&db);
    for part in [
        name.as_str(),
        "cannot be opened",
        "not what was written",
        &format!("block {}", at / BLOCK),
    ] {
        assert!(detail.contains(part), "{detail}");
    }
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 0);
    assert!(db.query("SELECT id FROM t").unwrap().is_empty());
    for sql in [
        "INSERT INTO t VALUES (900000, 'x', 1)",
        "INSERT INTO t VALUES (5, 'x', 5)",
    ] {
        let err = error_of(db.execute(sql), sql);
        assert!(
            err.contains(&name) && err.contains("cannot be opened"),
            "{sql}: {err}"
        );
    }
    refused_or_untouched(&db, "UPDATE t SET n = 0", &name);
    refused_or_untouched(&db, "DELETE FROM t", &name);
    let err = vacuum_error(&db);
    assert!(err.contains(&name), "VACUUM: {err}");
    assert_eq!(
        std::fs::read(path).unwrap(),
        damaged,
        "the file was touched"
    );
    db.close().unwrap();
    assert_eq!(std::fs::read(path).unwrap(), damaged);

    assert_restored(root, &files, 300);
    assert_eq!(
        text_of(
            &Database::open(root).unwrap(),
            "SELECT s FROM t WHERE id = 150"
        ),
        Some(value_of(150))
    );
}

/// 头部说有尾表而长度对不上、尾表自己被改、说没有尾表而行号表后面还有字节 —— 都是打不开。
/// 最后一条特别要紧: 标记位丢了不能让一个带尾表的文件变成"没人核对"的文件。
#[test]
fn a_file_that_disagrees_with_itself_about_its_checksums_is_not_opened() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = small_text_table(root);
    let (path, original) = &files[0];
    let name = segment_name(path);
    let data_end = data_end_of(original);
    let mut variants: Vec<(&str, Vec<u8>, &str)> = Vec::new();
    variants.push((
        "flag off, trailer still there",
        {
            let mut b = original.clone();
            b[142] = 0;
            b
        },
        "ends right after its row map",
    ));
    variants.push(("trailer", flips(original, data_end), "block 0"));
    let mut short = original.clone();
    short.truncate(short.len() - 1);
    variants.push(("short", short, "cannot be opened"));
    variants.push((
        "row map",
        flips(original, data_end - 1),
        "not what was written",
    ));

    for (what, damaged, expected) in variants {
        std::fs::write(path, &damaged).unwrap();
        let db = Database::open(root).unwrap();
        let detail = failed_segments_check(&db);
        assert!(
            detail.contains(&name) && detail.contains(expected),
            "{what}: {detail}"
        );
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 0, "{what}");
        db.close().unwrap();
    }
    assert_restored(root, &files, 300);
}

/// 0.18.8 之前写的文件没有尾表: 照旧读; `doctor()` 把它们数出来。
#[test]
fn a_file_written_before_checksums_is_read_and_counted() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = small_text_table(root);
    let (path, _) = &files[0];
    let without = common::as_written_before_checksums(std::fs::read(path).unwrap());
    std::fs::write(path, &without).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 150"),
        Some(value_of(150))
    );
    let layout = check_of(&db.doctor(), "table.t.layout").detail.clone();
    assert!(layout.contains("checksummed=0 unchecked=1"), "{layout}");
    assert!(!has_segments_check(&db));
    db.close().unwrap();
}

/// 大段（超过 8 MiB, 按需读）里列的一个字节坏了: 读到那一块才发现。点读只读那一行要的那几个
/// 字节, 所以只有字符串落在那一块里的行读 NULL, 其余的行、其余的列照常; 行数不变。发现之后
/// 表不收新行, 往下写的路径报错, 文件不动。0.18.7 上这几行读出来是改过的字节。
#[test]
fn a_flipped_byte_in_a_lazily_read_segment_blanks_only_the_values_it_covers() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = large_table(root, 0);
    let base_rows = 400_000;
    let (path, original) = files
        .iter()
        .find(|(_, bytes)| bytes.len() > 8 * 1024 * 1024)
        .unwrap();
    let name = segment_name(path);
    let (offsets, strings) = text_layout_of(original, 1);
    let at = strings + offset_of(original, offsets, 200_150);
    let block = at / BLOCK;
    let damaged = flips(original, at);
    std::fs::write(path, &damaged).unwrap();

    // 字符串与这一块相交的行。
    let rows = rows_of(original);
    let covered: Vec<i64> = (0..rows)
        .filter(|&i| {
            let a = strings + offset_of(original, offsets, i);
            let b = strings + offset_of(original, offsets, i + 1);
            a < (block + 1) * BLOCK && b > block * BLOCK
        })
        .map(|i| i as i64)
        .collect();
    assert!(
        covered.contains(&200_150) && covered.len() > 10,
        "{covered:?}"
    );

    let db = Database::open(root).unwrap();
    // 还没有人读到那一块: 什么都还不知道。
    assert!(!has_segments_check(&db));
    for id in [200_150i64, covered[0], covered[covered.len() - 1]] {
        assert_eq!(
            text_of(&db, &format!("SELECT s FROM t WHERE id = {id}")),
            None,
            "{id}"
        );
    }
    for id in [
        covered[0] - 1,
        covered[covered.len() - 1] + 1,
        5,
        base_rows - 5,
    ] {
        assert_eq!(
            text_of(&db, &format!("SELECT s FROM t WHERE id = {id}")),
            Some(value_of(id)),
            "{id}"
        );
    }
    assert_eq!(scalar(&db, "SELECT n FROM t WHERE id = 200150"), 200_150);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), base_rows);

    let detail = failed_segments_check(&db);
    for part in [
        name.as_str(),
        "damaged",
        "not what was written",
        &format!("block {block}"),
    ] {
        assert!(detail.contains(part), "{detail}");
    }
    for (sql, what) in [
        ("INSERT INTO t VALUES (900000, 'x', 1)", "INSERT"),
        ("UPDATE t SET n = n + 1 WHERE id = 5", "UPDATE"),
        ("UPDATE t SET n = n + 1", "UPDATE over a scan"),
        ("DELETE FROM t WHERE id = 5", "DELETE"),
    ] {
        let err = error_of(db.execute(sql), what);
        assert!(
            err.contains(&name) && err.contains("damaged"),
            "{what}: {err}"
        );
    }
    // `INSERT … SELECT` 的 SELECT 是只读路径: 读完对一句, 有 NULL 不往下写。
    db.execute("CREATE TABLE u (id INT PRIMARY KEY, s TEXT)")
        .unwrap();
    // 行粒度: 坏块外面的行照常读出来, 每一列都在自己的位置上、值是对的。（整列解不开的列
    // 留在原位、不串位的回归在 `test_unreadable_column.rs`。）
    for sql in [
        "SELECT id, s FROM t LIMIT 3",
        "SELECT s, id FROM t LIMIT 3",
        "SELECT id, s, n FROM t LIMIT 3",
        "SELECT n, s, id FROM t LIMIT 3",
    ] {
        let rows = db.query(sql).unwrap();
        assert_eq!(rows.len(), 3, "{sql}");
        for (id, row) in rows.iter().enumerate() {
            assert_eq!(row.len(), sql.matches(',').count() + 1, "{sql}: {row:?}");
            for value in row {
                match value {
                    Value::Integer(n) => assert_eq!(*n, id as i64, "{sql}: {row:?}"),
                    Value::Text(s) => {
                        assert_eq!(s.as_str(), value_of(id as i64), "{sql}: {row:?}")
                    }
                    other => panic!("{sql}: {other:?}"),
                }
            }
        }
    }
    // 坏块里面的行: 那一列是 NULL, 同一行的其余列照常。
    for (sql, expected) in [
        (
            "SELECT id, s FROM t WHERE id = 200150",
            vec![Value::Integer(200_150), Value::Null],
        ),
        (
            "SELECT s, n FROM t WHERE id = 200150",
            vec![Value::Null, Value::Integer(200_150)],
        ),
        (
            "SELECT n, s, id FROM t WHERE id = 200150",
            vec![
                Value::Integer(200_150),
                Value::Null,
                Value::Integer(200_150),
            ],
        ),
    ] {
        assert_eq!(db.query(sql).unwrap(), vec![expected], "{sql}");
    }
    let err = error_of(
        db.execute("INSERT INTO u SELECT id, s FROM t"),
        "INSERT … SELECT",
    );
    assert!(err.contains(&name) && err.contains("damaged"), "{err}");
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM u"), 0);
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE n = id"),
        base_rows,
        "rows were changed"
    );
    let err = vacuum_error(&db);
    assert!(err.contains(&name), "VACUUM: {err}");
    assert_eq!(
        std::fs::read(path).unwrap(),
        damaged,
        "the file was touched"
    );
    db.close().unwrap();
    assert_eq!(std::fs::read(path).unwrap(), damaged);

    assert_restored(root, &files, base_rows);
}

/// 大段里的一块坏了: 字节落在这一块里的行读不出来 —— 只是这些行, 无论是点读、整列扫描
/// 还是聚合, 回答都是同一批行。定长列的值区、空值位图, 文本列的字符串、偏移表、空值位图各
/// 试一处。此前只有点读是按行的: 整列读到坏块, 那一列整列都成了 NULL —— `WHERE id = x` 是
/// NULL、全表扫却 40 万行全是 NULL。（严格扫描在这种段上停在第一行读不出来的地方, 见
/// `test_strict_row_scan.rs`。）
#[test]
fn a_bad_block_takes_the_same_rows_whichever_way_the_column_is_read() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = large_table(root, 0);
    let rows = 400_000i64;
    let (path, original) = files
        .iter()
        .find(|(_, bytes)| bytes.len() > 8 * 1024 * 1024)
        .unwrap();
    let name = segment_name(path);
    let n = rows as usize;
    let null_bytes = n.div_ceil(8);
    let (n_offset, _) = entry_of(original, 2);
    assert_eq!(
        original[n_offset], 0,
        "precondition: an uncompressed INT column"
    );
    let n_values = n_offset + 1 + null_bytes;
    let (s_offset, _) = entry_of(original, 1);
    let (s_offsets, s_strings) = text_layout_of(original, 1);
    let block_of = |at: usize| (at / BLOCK * BLOCK, (at / BLOCK + 1) * BLOCK);

    // (哪一处, 列, 改哪个字节, 读不出来的行)
    let mut cases: Vec<(&str, usize, usize, Vec<i64>)> = Vec::new();
    {
        let at = n_values + 8 * 300_000 + 3;
        let (bs, be) = block_of(at);
        let hit = (0..rows)
            .filter(|&i| {
                let a = n_values + 8 * i as usize;
                a < be && a + 8 > bs
            })
            .collect();
        cases.push(("the values of the INT column", 2, at, hit));
    }
    {
        let at = n_offset + 1 + 200_000 / 8;
        let (bs, be) = block_of(at);
        let hit = (0..rows)
            .filter(|&i| {
                let a = n_offset + 1 + i as usize / 8;
                bs <= a && a < be
            })
            .collect();
        cases.push(("the null bitmap of the INT column", 2, at, hit));
    }
    {
        let at = s_strings + offset_of(original, s_offsets, 200_150);
        let (bs, be) = block_of(at);
        let hit = (0..rows)
            .filter(|&i| {
                let i = i as usize;
                let a = s_strings + offset_of(original, s_offsets, i);
                let b = s_strings + offset_of(original, s_offsets, i + 1);
                a < be && b > bs
            })
            .collect();
        cases.push(("the strings of the TEXT column", 1, at, hit));
    }
    {
        let at = s_offsets + 200_150 * 4 + 1;
        let (bs, be) = block_of(at);
        let mut hit = std::collections::BTreeSet::new();
        for entry in 0..=n {
            let a = s_offsets + entry * 4;
            if a < be && a + 4 > bs {
                // 用到这一项的两行。
                hit.insert(entry as i64 - 1);
                hit.insert(entry as i64);
            }
        }
        let hit = hit.into_iter().filter(|&r| r >= 0).collect();
        cases.push(("the offset table of the TEXT column", 1, at, hit));
    }
    {
        let at = s_offset + 1 + 200_000 / 8;
        let (bs, be) = block_of(at);
        let hit = (0..rows)
            .filter(|&i| {
                let a = s_offset + 1 + i as usize / 8;
                bs <= a && a < be
            })
            .collect();
        cases.push(("the null bitmap of the TEXT column", 1, at, hit));
    }

    for (what, col, at, hit) in cases {
        assert!(
            hit.len() >= 2 && hit[0] > 0 && hit[hit.len() - 1] < rows - 1,
            "{what}: {hit:?}"
        );
        let damaged = flips(original, at);
        std::fs::write(path, &damaged).unwrap();
        let column = ["id", "s", "n"][col];
        let (first, last) = (hit[0], hit[hit.len() - 1]);
        let written = |id: i64| {
            if col == 2 {
                Value::Integer(id)
            } else {
                Value::Text(value_of(id).into())
            }
        };
        let cell = |db: &Database, id: i64| {
            let got = db
                .query(&format!("SELECT {column} FROM t WHERE id = {id}"))
                .unwrap();
            assert_eq!(got.len(), 1, "{what}: id {id}: {} rows", got.len());
            got[0][0].clone()
        };

        let db = Database::open(root).unwrap();
        // 点读: 落在坏块里的行是 NULL, 紧挨着的行照常。
        for id in [first, hit[hit.len() / 2], last] {
            assert_eq!(cell(&db, id), Value::Null, "{what}: point read of id {id}");
        }
        for id in [first - 1, last + 1] {
            assert_eq!(cell(&db, id), written(id), "{what}: point read of id {id}");
        }
        // 整列读: 同一批行。
        assert_eq!(
            ids_of(&db, &format!("SELECT id FROM t WHERE {column} IS NULL")),
            hit,
            "{what}: the scan's NULL rows"
        );
        assert_eq!(
            scalar(
                &db,
                &format!("SELECT COUNT(*) FROM t WHERE {column} IS NOT NULL")
            ),
            (rows - hit.len() as i64),
            "{what}"
        );
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), rows, "{what}");
        // 其余的列不受影响。
        let other = if col == 2 { "s" } else { "n" };
        assert_eq!(
            scalar(
                &db,
                &format!("SELECT COUNT(*) FROM t WHERE {other} IS NOT NULL")
            ),
            rows,
            "{what}: {other}"
        );
        assert!(failed_segments_check(&db).contains(&name), "{what}");
        db.close().unwrap();

        // 按行读的扫描（宽松）与按行读的严格扫描。
        let engine = motedb::MoteDB::open(root).unwrap();
        let mut null_rows = Vec::new();
        for found in engine.scan_table_rows_streaming("t").unwrap() {
            let (_, row) = found.unwrap();
            if row[col] == Value::Null {
                null_rows.push(match &row[0] {
                    Value::Integer(id) => *id,
                    other => panic!("{what}: {other:?}"),
                });
            }
        }
        assert_eq!(null_rows, hit, "{what}: the row reader's NULL rows");
        drop(engine);
        std::fs::write(path, original).unwrap();
    }

    assert_restored(root, &files, rows);
}

/// compact 模式（for_edge / robotics / embodied 的默认）的大表: 定长列是分页 zstd（flag 3,
/// 每页 8 KiB 载荷、独立解压）, 文本列是整列一个 zstd 帧（flag 2）。坏块压着的页不解, 那几页
/// 盖到的行读不出来, 其余的行、其余的列照常 —— 与默认模式同一个粒度; 整列一帧的列解不到一半,
/// 整列读不出来, 点读和扫描都一样。
#[test]
fn in_compact_storage_a_damaged_page_takes_its_rows_and_a_damaged_frame_the_column() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let rows = 200_000i64;
    let (files, written) = large_compact_table(root, rows);
    let (path, original) = &files[0];
    let name = segment_name(path);
    assert!(
        original.len() > 8 * 1024 * 1024,
        "precondition: a lazily loaded file"
    );
    let block_of = |at: usize| (at / BLOCK * BLOCK, (at / BLOCK + 1) * BLOCK);

    // ── 定长列 `n`: 分页 zstd ──
    let pages = paged_pages_of(original, 2);
    let (page_at, page_len) = pages[pages.len() / 2];
    let at = page_at + page_len / 2;
    let (bs, be) = block_of(at);
    let lost: Vec<usize> = pages
        .iter()
        .enumerate()
        .filter(|(_, &(start, len))| start < be && start + len > bs)
        .map(|(page, _)| page)
        .collect();
    assert!(!lost.is_empty(), "the flipped byte lies in a page");
    // 页 `p` 盖住载荷的 [8192·p, min(8192·(p+1), len)); 行的空值位或值的字节落在里面。
    let null_bytes = (rows as usize).div_ceil(8);
    let payload_len = null_bytes + rows as usize * 8;
    let hit: Vec<i64> = (0..rows)
        .filter(|&i| {
            let i = i as usize;
            let value_at = null_bytes + 8 * i;
            lost.iter().any(|&page| {
                let a = page * 8192;
                let b = ((page + 1) * 8192).min(payload_len);
                (i / 8 < b && i / 8 + 1 > a) || (value_at < b && value_at + 8 > a)
            })
        })
        .collect();
    let (first, last) = (hit[0], hit[hit.len() - 1]);
    assert!(
        hit.len() >= 2 && first > 0 && last < rows - 1,
        "{lost:?}: {hit:?}"
    );
    let (expected_n, expected_s): (i64, String) = {
        let db = Database::open(root).unwrap();
        let n = match &db.query("SELECT n FROM t WHERE id = 5").unwrap()[0][0] {
            Value::Integer(n) => *n,
            other => panic!("{other:?}"),
        };
        let s = match &db.query("SELECT s FROM t WHERE id = 5").unwrap()[0][0] {
            Value::Text(s) => s.to_string(),
            other => panic!("{other:?}"),
        };
        db.close().unwrap();
        (n, s)
    };
    assert_eq!(expected_n, written.0[5]);
    assert_eq!(expected_s, written.1[5]);
    let damaged = flips(original, at);
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    for id in [first, hit[hit.len() / 2], last] {
        assert_eq!(
            db.query(&format!("SELECT n FROM t WHERE id = {id}"))
                .unwrap(),
            vec![vec![Value::Null]],
            "point read of id {id}"
        );
    }
    // 一开库就点读（列还没有被整列解码过）: 与之后的读法同一批行。
    for id in [0i64, 5, first - 1, last + 1] {
        assert_eq!(
            db.query(&format!("SELECT n FROM t WHERE id = {id}"))
                .unwrap(),
            vec![vec![Value::Integer(written.0[id as usize])]],
            "the first point read, id {id}"
        );
    }
    for id in [first - 1, last + 1] {
        assert_eq!(
            db.query(&format!("SELECT n FROM t WHERE id = {id}"))
                .unwrap(),
            vec![vec![Value::Integer(written.0[id as usize])]],
            "point read of id {id}"
        );
    }
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE n IS NULL"), hit);
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE n IS NOT NULL"),
        rows - hit.len() as i64
    );
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE s IS NOT NULL"),
        rows
    );
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE id IS NOT NULL"),
        rows
    );
    assert!(failed_segments_check(&db).contains(&name));
    db.close().unwrap();
    let engine = motedb::MoteDB::open(root).unwrap();
    let mut null_rows = Vec::new();
    for found in engine.scan_table_rows_streaming("t").unwrap() {
        let (_, row) = found.unwrap();
        if row[2] == Value::Null {
            null_rows.push(match &row[0] {
                Value::Integer(id) => *id,
                other => panic!("{other:?}"),
            });
        }
    }
    assert_eq!(null_rows, hit, "the row reader's NULL rows");
    drop(engine);
    std::fs::write(path, original).unwrap();

    // ── 文本列 `s`: 整列一个 zstd 帧 ──
    let (s_offset, s_size) = entry_of(original, 1);
    assert_eq!(original[s_offset], 2, "precondition: one zstd frame");
    let at = s_offset + 1 + s_size / 2;
    let damaged = flips(original, at);
    std::fs::write(path, &damaged).unwrap();
    let db = Database::open(root).unwrap();
    for id in [0i64, 5, rows / 2, rows - 1] {
        assert_eq!(
            db.query(&format!("SELECT s FROM t WHERE id = {id}"))
                .unwrap(),
            vec![vec![Value::Null]],
            "point read of id {id}"
        );
    }
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE s IS NULL"), rows);
    // 其余的列照常。
    assert_eq!(
        scalar(
            &db,
            "SELECT COUNT(*) FROM t WHERE n IS NOT NULL AND id IS NOT NULL"
        ),
        rows
    );
    let rows_back = db
        .query("SELECT n FROM t WHERE id >= 10 AND id < 20")
        .unwrap();
    for (id, row) in rows_back.iter().enumerate() {
        assert_eq!(row[0], Value::Integer(written.0[10 + id]));
    }
    assert!(failed_segments_check(&db).contains(&name));
    db.close().unwrap();

    // 修好放回去: 一切照旧。
    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), rows);
    for id in [5i64, first, last, rows - 1] {
        let got = db
            .query(&format!("SELECT n, s FROM t WHERE id = {id}"))
            .unwrap();
        assert_eq!(
            got,
            vec![vec![
                Value::Integer(written.0[id as usize]),
                Value::Text(written.1[id as usize].clone().into()),
            ]],
            "id {id}"
        );
    }
    assert!(!has_segments_check(&db));
    db.close().unwrap();
}

/// 分页 zstd 列（flag 3）的每一页在文件里的位置: `[flag][页数: u32][每页字节数: u32 × 页数][页…]`。
fn paged_pages_of(bytes: &[u8], col: usize) -> Vec<(usize, usize)> {
    let (offset, _) = entry_of(bytes, col);
    assert_eq!(bytes[offset], 3, "precondition: a paged zstd column");
    let count = u32::from_le_bytes(bytes[offset + 1..offset + 5].try_into().unwrap()) as usize;
    let sizes = offset + 5;
    let mut pages = Vec::with_capacity(count);
    let mut at = sizes + count * 4;
    for page in 0..count {
        let size = u32::from_le_bytes(
            bytes[sizes + page * 4..sizes + page * 4 + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        pages.push((at, size));
        at += size;
    }
    pages
}

fn noise(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state
}

/// compact 模式的 `t (id INT PRIMARY KEY, s TEXT, n INT)`, `rows` 行, 一段: `n` 是伪随机整数
/// （分页 zstd）, `s` 是 48 个十六进制字符（整列 zstd）—— 压不动, 文件超过 8 MiB。
fn large_compact_table(root: &Path, rows: i64) -> (Files, (Vec<i64>, Vec<String>)) {
    let config = motedb::DBConfig {
        compact_storage: true,
        max_result_rows: None,
        ..Default::default()
    };
    let db = Database::create_with_config(root, config).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, s TEXT, n INT)")
        .unwrap();
    let mut state = 0x9E3779B97F4A7C15u64;
    let mut ns = Vec::with_capacity(rows as usize);
    let mut ss = Vec::with_capacity(rows as usize);
    let mut id = 0i64;
    while id < rows {
        let mut sql = String::from("INSERT INTO t VALUES ");
        for i in 0..2000 {
            if i > 0 {
                sql.push(',');
            }
            let n = (noise(&mut state) % 1_000_000) as i64;
            let s: String = (0..12)
                .map(|_| format!("{:04x}", (noise(&mut state) >> 32) as u16))
                .collect();
            ns.push(n);
            ss.push(s.clone());
            sql.push_str(&format!("({}, '{s}', {n})", id + i));
        }
        db.execute(&sql).unwrap();
        id += 2000;
    }
    db.checkpoint().unwrap();
    db.close().unwrap();
    let files = segment_files(root, "t");
    assert_eq!(files.len(), 1, "precondition: one segment");
    (files, (ns, ss))
}

/// 更糟的一种: 大段里行号表的键坏了一个字节。键读不出来的行放不回去, 所以这一段从表里摘掉
/// —— 与"打不开的段"一样, 从发现的那一刻起它的行不再出现在任何回答里, 谁也不按行号表的
/// 估计值交出行; 表不收新行; `doctor()` 说出是哪一段、坏在哪。0.18.7 上什么都没发现: 改过的
/// 那个键照样拿去找行、算行号。
#[test]
fn a_flipped_byte_in_the_keys_of_a_lazily_read_segment_takes_its_rows_out_of_the_table() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = large_table(root, 10);
    let base_rows = 400_000;
    let (path, original) = files
        .iter()
        .find(|(_, bytes)| bytes.len() > 8 * 1024 * 1024)
        .unwrap();
    let name = segment_name(path);
    // 第 1000 行的键（u64）的中间一个字节。
    let at = row_map_offset_of(original) + 1000 * 8 + 3;
    let damaged = flips(original, at);
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    let mut answered: Vec<(&str, Vec<Vec<Value>>)> = Vec::new();
    for sql in [
        "SELECT id FROM t WHERE id = 1000",
        "SELECT COUNT(*) FROM t WHERE n >= 0",
        "SELECT MIN(id), MAX(id) FROM t",
        "SELECT id FROM t ORDER BY id DESC LIMIT 3",
        "SELECT id FROM t",
    ] {
        match db.query(sql) {
            Ok(rows) => answered.push((sql, rows)),
            Err(e) => assert!(
                e.to_string().contains(&name) && e.to_string().contains("damaged"),
                "{sql}: {e}"
            ),
        }
    }
    // 没有一条回答带着底段的行。
    for (sql, rows) in answered.iter().filter(|(sql, _)| sql.contains("SELECT id")) {
        for row in rows {
            for value in row {
                if let Value::Integer(i) = value {
                    assert!(
                        *i >= base_rows,
                        "{sql} answered from the damaged segment: {i}"
                    );
                }
            }
        }
    }
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 10);
    assert_eq!(
        ids_of(&db, "SELECT id FROM t"),
        (base_rows..base_rows + 10).collect::<Vec<i64>>()
    );
    let detail = failed_segments_check(&db);
    for part in [
        name.as_str(),
        "row map keeps its keys",
        "not what was written",
    ] {
        assert!(detail.contains(part), "{detail}");
    }
    for (sql, what) in [
        ("INSERT INTO t VALUES (900000, 'x', 1)", "INSERT"),
        ("UPDATE t SET n = 0", "UPDATE"),
    ] {
        let err = error_of(db.execute(sql), what);
        assert!(
            err.contains(&name) && err.contains("damaged"),
            "{what}: {err}"
        );
    }
    let err = vacuum_error(&db);
    assert!(err.contains(&name), "VACUUM: {err}");
    assert_eq!(
        std::fs::read(path).unwrap(),
        damaged,
        "the file was touched"
    );
    db.close().unwrap();

    // The table's row counter says the same. It is seeded without the rows of
    // a segment whose keys cannot be read, and used to lose the rows that
    // remain when that segment was then taken out: `COUNT(*)`, which answers
    // from it with the vectorized executor off, said 0.
    let engine = motedb::MoteDB::open(root).unwrap();
    assert_eq!(engine.fast_row_count("t"), Some(10));
    drop(engine);

    // 重开也是一样: 第一次读到键的时候再摘一次。
    let db = Database::open(root).unwrap();
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE n >= 0"),
        (base_rows..base_rows + 10).collect::<Vec<i64>>()
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 10);
    db.close().unwrap();

    assert_restored(root, &files, base_rows + 10);
}
