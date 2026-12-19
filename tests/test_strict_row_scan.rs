//! `scan_table_rows_streaming_strict` / `scan_table_rows_batched_strict`: 读出来的行要往下写的
//! 调用方用的形式 —— 段里读不出来的值是 `Err`。宽松的 `scan_table_rows_streaming` /
//! `scan_table_rows_batched` 把它当 NULL 给出来, 那是给只读的 SELECT 用的。
//!
//! 0.18.7 只有宽松的形式: 一列解不开的表, 每一行的这一列都是 NULL, 建索引、导出照样往下
//! 走, 把 NULL 写了进去。这两个函数是 0.18.8 新加的, 所以这个文件在 0.18.7 上编不过;
//! 宽松那条路的 NULL 是 0.18.7 的行为, 这里作为对照留着。损伤本身的回归在
//! `test_text_offset_table.rs`、`test_unreadable_column.rs`。
//!
//! 这两个函数在引擎 `MoteDB` 上（`Database` 是它外面那层）: 建表用 `Database`, 扫描直接开
//! 引擎。

use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};

#[path = "common/mod.rs"]
mod common;
use tempfile::TempDir;

type Rows = Vec<(u64, Vec<Value>)>;

const HEADER_SIZE: usize = 144;
const ENTRY_SIZE: usize = 16;

/// `t (id INT PRIMARY KEY, s TEXT, n INT)`, 300 行, 一段: `s` 是 `value_of(id)`, `n` 是 id。
fn text_table(root: &Path) -> (PathBuf, Vec<u8>) {
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, s TEXT, n INT)")
        .unwrap();
    for id in 0..300 {
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, '{}', {id})",
            value_of(id)
        ))
        .unwrap();
    }
    db.checkpoint().unwrap();
    db.close().unwrap();
    // 0.18.8 的写盘端给段文件带了校验和: 这里要改文件的字节, 先把文件改回 0.18.7 的样子。
    let files = common::segment_files_as_written_before_checksums(root, "t");
    assert_eq!(files.len(), 1, "precondition: one segment");
    files.into_iter().next().unwrap()
}

fn value_of(id: u64) -> String {
    format!("row-{id:04}-{}", "x".repeat((id % 7) as usize))
}

fn entry_of(bytes: &[u8], col: usize) -> (usize, usize) {
    let at = HEADER_SIZE + col * ENTRY_SIZE;
    let offset = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()) as usize;
    let size = u64::from_le_bytes(bytes[at + 8..at + 16].try_into().unwrap()) as usize;
    (offset, size)
}

/// 第 150 个偏移挪到第 151 个的后面: 第 149、150、151 行的 `s` 读不出来, 其余的行照常。
fn scramble_one_offset(original: &[u8]) -> Vec<u8> {
    let (offset, _) = entry_of(original, 1);
    assert_eq!(
        original[offset], 0,
        "precondition: an uncompressed text column"
    );
    let rows = u32::from_le_bytes(original[8..12].try_into().unwrap()) as usize;
    let offsets = offset + 1 + rows.div_ceil(8);
    let entry = |i: usize| {
        let at = offsets + i * 4;
        u32::from_le_bytes(original[at..at + 4].try_into().unwrap())
    };
    let mut patched = original.to_vec();
    let at = offsets + 150 * 4;
    patched[at..at + 4].copy_from_slice(&(entry(151) + 3).to_le_bytes());
    patched
}

/// `s` 列的列索引项改成空: 整列解不开, 每一行的 `s` 都读不出来。
fn blank_the_text_column(original: &[u8]) -> Vec<u8> {
    let mut patched = original.to_vec();
    patched[HEADER_SIZE + ENTRY_SIZE..HEADER_SIZE + 2 * ENTRY_SIZE].fill(0);
    patched
}

fn text_of(row: &[Value]) -> Option<String> {
    match &row[1] {
        Value::Null => None,
        Value::Text(s) => Some(s.to_string()),
        other => panic!("s: {other:?}"),
    }
}

/// 300 行, 行号升序, `n` 是行号, `s` 是 `value_of(id)` —— `unreadable` 里的行除外（NULL）。
fn assert_whole_table(rows: &Rows, unreadable: &[u64]) {
    assert_eq!(rows.len(), 300);
    for (id, row) in rows {
        assert_eq!(row[0], Value::Integer(*id as i64));
        assert_eq!(row[2], Value::Integer(*id as i64));
        let expected = if unreadable.contains(id) {
            None
        } else {
            Some(value_of(*id))
        };
        assert_eq!(text_of(row), expected, "row {id}");
    }
}

fn collect_strict(iter: impl Iterator<Item = motedb::Result<(u64, Vec<Value>)>>) -> (Rows, String) {
    let mut read = Rows::new();
    for result in iter {
        match result {
            Ok(found) => read.push(found),
            Err(e) => return (read, e.to_string()),
        }
    }
    panic!("the strict scan gave no error from a column that cannot be read");
}

fn assert_names_the_segment(error: &str) {
    assert!(
        error.contains("0000000001.sst") && error.contains("column 1 cannot be read"),
        "{error}"
    );
}

/// 三个值读不出来的列: 宽松读是 NULL, 严格读在第一行读不出来的地方报错。
#[test]
fn strict_reads_are_errors_where_lenient_reads_are_null() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let (path, original) = text_table(root);
    std::fs::write(&path, scramble_one_offset(&original)).unwrap();
    let db = motedb::MoteDB::open(root).unwrap();
    let unreadable = [149, 150, 151];

    let lenient: Rows = db
        .scan_table_rows_streaming("t")
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_whole_table(&lenient, &unreadable);
    let mut lenient = Rows::new();
    for batch in db.scan_table_rows_batched("t", 64).unwrap() {
        lenient.extend(batch.unwrap());
    }
    assert_whole_table(&lenient, &unreadable);

    // 前 64 行是点读, 之后换成整列缓存的读取器: 第 149 行落在后者里。
    let (read, error) = collect_strict(db.scan_table_rows_streaming_strict("t").unwrap());
    assert_eq!(read.len(), 149);
    for (id, row) in &read {
        assert_eq!(text_of(&row[..]), Some(value_of(*id)));
    }
    assert_names_the_segment(&error);

    // 出错的那一批先把它前面读得出来的行交出来, 下一次调用再报错。
    let mut batches = db.scan_table_rows_batched_strict("t", 64).unwrap();
    let mut read = Rows::new();
    let error = loop {
        match batches.next() {
            Some(Ok(batch)) => read.extend(batch),
            Some(Err(e)) => break e.to_string(),
            None => panic!("the strict batched scan gave no error"),
        }
    };
    assert_eq!(read.len(), 149);
    for (id, row) in &read {
        assert_eq!(text_of(&row[..]), Some(value_of(*id)));
    }
    assert_names_the_segment(&error);
}

/// 整列解不开: 宽松读每一行的这一列都是 NULL, 严格读第一行就报错。
#[test]
fn a_column_that_cannot_be_decoded_at_all_is_null_lenient_and_an_error_strict() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let (path, original) = text_table(root);
    std::fs::write(&path, blank_the_text_column(&original)).unwrap();
    let db = motedb::MoteDB::open(root).unwrap();

    let lenient: Rows = db
        .scan_table_rows_streaming("t")
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_whole_table(&lenient, &(0..300).collect::<Vec<u64>>());
    let mut lenient = Rows::new();
    for batch in db.scan_table_rows_batched("t", 100).unwrap() {
        lenient.extend(batch.unwrap());
    }
    assert_whole_table(&lenient, &(0..300).collect::<Vec<u64>>());

    // 点读（前 64 行）与整列缓存的读取器都在第一行报错。
    let (read, error) = collect_strict(db.scan_table_rows_streaming_strict("t").unwrap());
    assert!(read.is_empty(), "{} rows were handed out", read.len());
    assert_names_the_segment(&error);
    let (read, error) = collect_strict(
        db.scan_table_rows_batched_strict("t", 0)
            .unwrap()
            .flat_map(|batch| match batch {
                Ok(rows) => rows.into_iter().map(Ok).collect::<Vec<_>>(),
                Err(e) => vec![Err(e)],
            }),
    );
    assert!(read.is_empty(), "{} rows were handed out", read.len());
    assert_names_the_segment(&error);
}

/// 健康的表上两种读法给出同一批行。
#[test]
fn on_a_healthy_table_both_reads_give_the_same_rows() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    text_table(root);
    let db = motedb::MoteDB::open(root).unwrap();
    let lenient: Rows = db
        .scan_table_rows_streaming("t")
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let strict: Rows = db
        .scan_table_rows_streaming_strict("t")
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_whole_table(&lenient, &[]);
    assert_eq!(lenient, strict);
}

/// 大段（超过 8 MiB, 按需读块）里定长列的值区坏了一块: 严格扫描交出坏块前面的行, 在第一行
/// 读不出来的地方报错, 说出是哪一段; 宽松扫描把这一行交成 NULL, 其余照常 —— 两种读法读不
/// 出来的是同一批行（`test_segment_checksums.rs`）。0.18.7 上没有坏块这回事: 改过的字节
/// 当值读出来, 这个文件也编不过。
#[test]
fn a_bad_block_in_a_lazily_read_segment_stops_the_strict_scan_at_its_first_row() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let (path, original) = large_table(root);
    let rows = 400_000usize;
    let null_bytes = rows.div_ceil(8);
    let (n_offset, _) = entry_of(&original, 2);
    assert_eq!(
        original[n_offset], 0,
        "precondition: an uncompressed INT column"
    );
    let values = n_offset + 1 + null_bytes;
    // 第 30 万行的值中间一个字节; 坏块盖到 512 行。
    let at = values + 8 * 300_000 + 3;
    let block = at / 4096;
    // 值的起点不在块边界上: 跨过块起点的第一行已经算坏块盖到。
    let first = (block * 4096).saturating_sub(values) / 8;
    let last = (((block + 1) * 4096 - values).div_ceil(8)).min(rows) - 1;
    assert!(first <= 300_000 && 300_000 <= last, "{first}..={last}");
    let mut damaged = original.clone();
    damaged[at] ^= 0x40;
    std::fs::write(&path, &damaged).unwrap();

    let db = motedb::MoteDB::open(root).unwrap();
    let mut scan = db.scan_table_rows_streaming_strict("t").unwrap();
    let mut read = 0usize;
    let err = loop {
        match scan.next() {
            Some(Ok((_, row))) => {
                assert_eq!(row[2], Value::Integer(read as i64), "row {read}");
                read += 1;
            }
            Some(Err(e)) => break e.to_string(),
            None => panic!("the strict scan read every row"),
        }
    };
    assert_eq!(read, first, "the strict scan stopped late: {err}");
    let name = path.file_name().unwrap().to_string_lossy().to_string();
    assert!(
        err.contains(&name) && err.contains("cannot be read"),
        "{err}"
    );
}

/// `t (id INT PRIMARY KEY, s TEXT, n INT)`, 40 万行, 一段, 文件超过 8 MiB（按需读）。
fn large_table(root: &Path) -> (PathBuf, Vec<u8>) {
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, s TEXT, n INT)")
        .unwrap();
    let mut id = 0u64;
    while id < 400_000 {
        let mut sql = String::from("INSERT INTO t VALUES ");
        for i in 0..2000u64 {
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
    let dir = root.join("columnar_ms").join("t");
    let paths: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "sst"))
        .collect();
    assert_eq!(paths.len(), 1, "precondition: one segment");
    let original = std::fs::read(&paths[0]).unwrap();
    assert!(
        original.len() > 8 * 1024 * 1024,
        "precondition: a lazily loaded file"
    );
    (paths[0].clone(), original)
}
