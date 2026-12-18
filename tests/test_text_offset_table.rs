//! 文本列的偏移表逐项校验。
//!
//! 文本 / BLOB 列的载荷是 `[标志][空值位图][偏移 u32 × (行数 + 1)][字符串字节]`: 第 i 行的值是
//! 字节区里的 `[offsets[i], offsets[i+1])`。写入端写下的不变式: `offsets[0] = 0`、单调不减、
//! `offsets[n]` 等于字节区的长度。0.18.7 及以前读的时候没有人核对它 —— 载荷的总长对得上就
//! 当它是对的。
//!
//! 现在: 一列的偏移表第一次被读到时整表验一遍（单调、不越过字节区、落在 UTF-8 字符边界
//! 上）, 进程内记住结果。用到对不上条目的行读不出来（SELECT 里是 NULL）: 条目越过字节区的,
//! 是它自己错了, 用到它的两行读不出来; 相邻两项倒着走的, 说不出错的是哪一项, 两项都算,
//! 三行读不出来; 其余行照常。
//!
//! 发现了这样一列, 这一段就算损坏了, 与 0.18.7 里"打不开的段"同一套处理: `doctor()` 报
//! FAIL, 表不收新行、不建索引、合并拒绝。合并、建全文索引、`INSERT … SELECT`、UPDATE 取
//! 旧行这些"读了要往下写"的路径遇到读不出来的值都报错, 不把 NULL 写下去。文件一个字节不动。
//!
//! 这里每一条都先在未修改的 0.18.7 上复现。

use motedb::database::doctor::DoctorStatus;
use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const HEADER_SIZE: usize = 144;
const ENTRY_SIZE: usize = 16;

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

/// 段文件里第 `col` 列的列索引项 `(offset, size)`。
fn entry_of(bytes: &[u8], col: usize) -> (usize, usize) {
    let at = HEADER_SIZE + col * ENTRY_SIZE;
    let offset = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()) as usize;
    let size = u64::from_le_bytes(bytes[at + 8..at + 16].try_into().unwrap()) as usize;
    (offset, size)
}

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

/// 查询的第一行第一列: `None` 是 NULL。
fn text_of(db: &Database, sql: &str) -> Option<String> {
    let rows = db.query(sql).unwrap();
    assert_eq!(rows.len(), 1, "{sql}: {} rows", rows.len());
    match &rows[0][0] {
        Value::Null => None,
        Value::Text(s) => Some(s.to_string()),
        Value::Blob(b) => Some(format!("<blob {} bytes>", b.len())),
        other => panic!("{sql}: {other:?}"),
    }
}

/// 一列未压缩的文本在段文件里的位置。标志字节之后是空值位图、偏移表、字符串字节。
struct TextRegions {
    end: usize,
    offsets: usize,
    strings: usize,
}

fn text_regions(bytes: &[u8], col: usize) -> TextRegions {
    let rows = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let (offset, size) = entry_of(bytes, col);
    assert_eq!(
        bytes[offset], 0,
        "precondition: an uncompressed text column"
    );
    let null_bytes = rows.div_ceil(8);
    let offsets = offset + 1 + null_bytes;
    let strings = offsets + (rows + 1) * 4;
    assert!(
        strings <= offset + size,
        "precondition: the column holds its offset table"
    );
    TextRegions {
        end: offset + size,
        offsets,
        strings,
    }
}

fn offset_of(bytes: &[u8], regions: &TextRegions, entry: usize) -> usize {
    let at = regions.offsets + entry * 4;
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
}

fn with_offset(bytes: &[u8], regions: &TextRegions, entry: usize, value: usize) -> Vec<u8> {
    let mut patched = bytes.to_vec();
    let at = regions.offsets + entry * 4;
    patched[at..at + 4].copy_from_slice(&(value as u32).to_le_bytes());
    patched
}

fn strings_len(regions: &TextRegions) -> usize {
    regions.end - regions.strings
}

fn value_of(id: i64) -> String {
    format!("row-{id:04}-{}", "x".repeat((id % 7) as usize))
}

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

/// `t (id INT PRIMARY KEY, s TEXT, n INT)`, `rows` 行, 一段: s 是 `value_of(id)`（每行
/// 不同）, n 是 id。
fn text_table(root: &Path, rows: i64) -> Files {
    let db = Database::create(root).unwrap();
    create_text_table(&db);
    insert_text_rows(&db, 0, rows);
    db.checkpoint().unwrap();
    db.close().unwrap();
    let files = segment_files(root, "t");
    assert_eq!(files.len(), 1, "precondition: one segment");
    files
}

/// 两段: 底段是第 0..300 行, 尾段是第 300..310 行。`VACUUM` 只在表里有两段以上时才合并。
fn two_segment_text_table(root: &Path) -> Files {
    let db = Database::create(root).unwrap();
    create_text_table(&db);
    insert_text_rows(&db, 0, 300);
    db.checkpoint().unwrap();
    insert_text_rows(&db, 300, 310);
    db.checkpoint().unwrap();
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

/// 合并（`VACUUM`）的报错。
fn vacuum_error(db: &Database) -> String {
    match db.execute("VACUUM") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("VACUUM merged a column whose offsets are scrambled"),
    }
}

fn assert_merge_refused(db: &Database, path: &Path, patched: &[u8]) {
    let err = vacuum_error(db);
    assert!(
        err.contains("the merge was stopped and the old segments were kept"),
        "{err}"
    );
    assert!(
        err.contains("0000000001.sst") || err.contains("cannot be read"),
        "{err}"
    );
    assert_eq!(std::fs::read(path).unwrap(), patched);
}

/// 这一段算损坏了: `doctor()` 报 FAIL, 表不收新行、改不了行、删不了行（报错说出段文件
/// `segment`, 如 `0000000001.sst`）。
fn assert_read_only(db: &Database, segment: &str) {
    let report = db.doctor();
    let check = report
        .checks
        .iter()
        .find(|c| c.name == "table.t.segments")
        .unwrap_or_else(|| {
            panic!(
                "doctor does not report the damaged segment: {:?}",
                report.checks
            )
        });
    assert_eq!(check.status, DoctorStatus::Fail, "{}", check.detail);
    assert!(
        check.detail.contains(segment) && check.detail.contains("damaged"),
        "{}",
        check.detail
    );
    for (sql, what) in [
        ("INSERT INTO t VALUES (900000, 'x', 900000)", "INSERT"),
        ("UPDATE t SET n = 0 WHERE id = 5", "UPDATE"),
        ("UPDATE t SET n = n + 1", "UPDATE without WHERE"),
        ("DELETE FROM t WHERE id = 5", "DELETE"),
    ] {
        let err = match db.execute(sql) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("{what} went into a table with a damaged segment"),
        };
        assert!(
            err.contains(segment) && err.contains("damaged"),
            "{what}: {err}"
        );
    }
}

/// 偏移倒着走: 第 150 项被挪到第 151 项的后面。说不出错的是哪一项, 两项都算: 用到它们的
/// 第 149、150、151 行读不出来 —— 不是空串, 不是别的行的字节; 其余的行照常。
#[test]
fn offsets_that_run_backwards_are_not_read_as_strings_or_as_empty_ones() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = text_table(root, 300);
    let (path, original) = &files[0];
    let regions = text_regions(original, 1);
    let patched = with_offset(
        original,
        &regions,
        150,
        offset_of(original, &regions, 151) + 3,
    );
    std::fs::write(path, &patched).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 150"), None);
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 149"), None);
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 151"), None);
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 152"),
        Some(value_of(152))
    );
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 148"),
        Some(value_of(148))
    );
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 5"),
        Some(value_of(5))
    );
    assert_eq!(scalar(&db, "SELECT n FROM t WHERE id = 150"), 150);

    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s IS NULL"),
        vec![149i64, 150, 151]
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE n >= 0"), 300);
    assert_eq!(scalar(&db, "SELECT COUNT(DISTINCT s) FROM t"), 297);

    // 没有全文索引时 LIKE 'abc%' 走前缀扫描。
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s LIKE 'row-014%'"),
        (140..149).collect::<Vec<i64>>()
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s LIKE 'row-015%'"),
        (152..160).collect::<Vec<i64>>()
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s = 'row-0150-xxx'"),
        Vec::<i64>::new()
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s = 'row-0151-xxxx'"),
        Vec::<i64>::new()
    );
    assert_eq!(
        ids_of(
            &db,
            &format!("SELECT id FROM t WHERE s = '{}'", value_of(152))
        ),
        vec![152]
    );
    assert_read_only(&db, "0000000001.sst");
    db.close().unwrap();
}

/// 最后一个偏移越过字节区的末尾: 只有最后一个值读不出来。
#[test]
fn a_last_offset_past_the_strings_makes_the_last_value_unreadable() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = text_table(root, 300);
    let (path, original) = &files[0];
    let regions = text_regions(original, 1);
    let patched = with_offset(original, &regions, 300, strings_len(&regions) + 100);
    std::fs::write(path, &patched).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 299"), None);
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 298"),
        Some(value_of(298))
    );
    assert_eq!(ids_of(&db, "SELECT id FROM t WHERE s IS NULL"), vec![299]);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    assert_eq!(scalar(&db, "SELECT COUNT(DISTINCT s) FROM t"), 299);
    db.close().unwrap();
}

/// 中间的一个偏移越过字节区的末尾: 用到它的两行（第 99、100 行）读不出来, 别的行照常。
#[test]
fn an_offset_past_the_strings_makes_the_two_rows_that_use_it_unreadable() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = text_table(root, 300);
    let (path, original) = &files[0];
    let regions = text_regions(original, 1);
    let patched = with_offset(original, &regions, 100, strings_len(&regions) + 1000);
    std::fs::write(path, &patched).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 99"), None);
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 100"), None);
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 101"),
        Some(value_of(101))
    );
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 98"),
        Some(value_of(98))
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s IS NULL"),
        vec![99i64, 100]
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s LIKE 'row-009%'"),
        (90..99).collect::<Vec<i64>>()
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s LIKE 'row-010%'"),
        (101..110).collect::<Vec<i64>>()
    );
    db.close().unwrap();
}

/// 读了要往下写的两条路径遇到这样的列都报错, 文件一个字节不动: 合并（`VACUUM`）、建全文
/// 索引。
#[test]
fn merges_and_text_index_builds_refuse_a_column_with_a_scrambled_offset_table() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = two_segment_text_table(root);
    let (path, original) = &files[0];
    let regions = text_regions(original, 1);
    let patched = with_offset(
        original,
        &regions,
        150,
        offset_of(original, &regions, 151) + 3,
    );
    std::fs::write(path, &patched).unwrap();

    let db = Database::open(root).unwrap();
    assert_merge_refused(&db, path, &patched);
    // 合并读到它的那一刻这一段就记成损坏的: 之后的合并在动手之前就拒绝。
    let err = vacuum_error(&db);
    assert!(
        err.contains("the merge was stopped and the old segments were kept")
            && err.contains("0000000001.sst is damaged"),
        "{err}"
    );
    let err = match db.execute("CREATE TEXT INDEX ft_s ON t (s)") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("CREATE TEXT INDEX built an index over a text column that cannot be read"),
    };
    assert!(
        err.contains("0000000001.sst") || err.contains("cannot be read"),
        "{err}"
    );
    assert_read_only(&db, "0000000001.sst");
    assert_eq!(std::fs::read(path).unwrap(), patched);

    db.checkpoint().unwrap();
    assert_eq!(std::fs::read(path).unwrap(), patched);
    db.close().unwrap();
    assert_eq!(std::fs::read(path).unwrap(), patched);

    // 修好放回去: 合并和建索引都照常。
    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    db.execute("CREATE TEXT INDEX ft_s ON t (s)").unwrap();
    assert_eq!(
        scalar(
            &db,
            "SELECT COUNT(*) FROM t WHERE MATCH(s, 'row-0151-xxxx')"
        ),
        1
    );
    db.execute("INSERT INTO t VALUES (2000, 'after', 2000)")
        .unwrap();
    db.execute("VACUUM").unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 311);
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s IS NULL"),
        Vec::<i64>::new()
    );
    db.close().unwrap();
}

/// 往下写的路径遇到读不出来的值都报错, 此时这条语句还没写任何东西: `INSERT … SELECT` 的
/// SELECT 与 UPDATE 按行号取回旧行走的是只读路径（读不出来的值是 NULL）, 此前 NULL 就
/// 这么写下去了 —— 现在读完对一句"读的过程中有没有段被发现损坏"; UPDATE、DELETE 走扫描
/// 的, 扫描是严格读或表已不收写入。文件一个字节不动, 读得出来的值一个没变; 文件修好放
/// 回去, 同一条语句照常。
#[test]
fn writing_paths_do_not_take_a_null_for_the_old_value() {
    for (sql, what) in [
        (
            "INSERT INTO u SELECT id, s FROM t",
            "INSERT … SELECT from t into u",
        ),
        (
            "UPDATE t SET n = n + 1 WHERE n BETWEEN 145 AND 155",
            "UPDATE fetching old rows by row id",
        ),
        ("UPDATE t SET n = n + 1", "UPDATE over a scan"),
        (
            "DELETE FROM t WHERE n BETWEEN 145 AND 155",
            "DELETE over a scan",
        ),
    ] {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let files = text_table(root, 300);
        let (path, original) = &files[0];
        let regions = text_regions(original, 1);
        let patched = with_offset(
            original,
            &regions,
            150,
            offset_of(original, &regions, 151) + 3,
        );
        std::fs::write(path, &patched).unwrap();

        // 刚打开: 损坏还没被发现, 这条语句的读是第一次读到它。
        let db = Database::open(root).unwrap();
        db.execute("CREATE TABLE u (id INT PRIMARY KEY, s TEXT)")
            .unwrap();
        let err = match db.execute(sql) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("{what} went through values that cannot be read"),
        };
        assert!(
            err.contains("0000000001.sst") && err.contains("damaged"),
            "{what}: {err}"
        );
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM u"), 0, "{what}");
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300, "{what}");
        assert_eq!(
            scalar(&db, "SELECT COUNT(*) FROM t WHERE n = id"),
            300,
            "{what}: rows were changed"
        );
        assert_eq!(std::fs::read(path).unwrap(), patched, "{what}");
        db.close().unwrap();
        assert_eq!(std::fs::read(path).unwrap(), patched, "{what}");

        // 修好放回去: 同一条语句照常。
        std::fs::write(path, original).unwrap();
        let db = Database::open(root).unwrap();
        db.execute(sql).unwrap();
        assert_read_write_back(&db, what);
        db.close().unwrap();
    }
}

/// [`writing_paths_do_not_take_a_null_for_the_old_value`] 的后半段: 文件修好之后同一条
/// 语句做成了什么。
fn assert_read_write_back(db: &Database, what: &str) {
    match what {
        "INSERT … SELECT from t into u" => {
            assert_eq!(scalar(db, "SELECT COUNT(*) FROM u"), 300, "{what}");
            assert_eq!(scalar(db, "SELECT COUNT(*) FROM t"), 300, "{what}");
        }
        "DELETE over a scan" => {
            assert_eq!(scalar(db, "SELECT COUNT(*) FROM t"), 289, "{what}");
        }
        _ => {
            assert_eq!(
                scalar(db, "SELECT COUNT(*) FROM t WHERE n = id + 1"),
                if what.starts_with("UPDATE fetching") {
                    11
                } else {
                    300
                },
                "{what}"
            );
        }
    }
}

/// 只读的查询: 读不出来的值就是 NULL, 此外与健康的表没有区别。同一批数据再建一张健康的
/// 表 `h`, 把这几行的 `s` 换成 NULL —— 同一组查询在两张表上的回答必须一样。
#[test]
fn queries_answer_as_if_the_unreadable_values_were_null() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let files = text_table(root, 300);
    let (path, original) = &files[0];
    let regions = text_regions(original, 1);
    let patched = with_offset(
        original,
        &regions,
        150,
        offset_of(original, &regions, 151) + 3,
    );
    std::fs::write(path, &patched).unwrap();

    let db = Database::open(root).unwrap();
    db.execute("CREATE TABLE h (id INT PRIMARY KEY, s TEXT, n INT)")
        .unwrap();
    for id in 0..300 {
        let s = if (149..=151).contains(&id) {
            "NULL".to_string()
        } else {
            format!("'{}'", value_of(id))
        };
        db.execute(&format!("INSERT INTO h VALUES ({id}, {s}, {id})"))
            .unwrap();
    }
    db.checkpoint().unwrap();

    let hit = value_of(152);
    let miss = value_of(150);
    for sql in [
        "SELECT * FROM t ORDER BY id",
        "SELECT id, s FROM t ORDER BY id",
        "SELECT id FROM t WHERE s IS NULL",
        "SELECT id FROM t WHERE s IS NOT NULL ORDER BY id",
        "SELECT COUNT(*), COUNT(s), COUNT(DISTINCT s) FROM t",
        "SELECT MIN(s), MAX(s) FROM t",
        "SELECT s, COUNT(*), SUM(n) FROM t GROUP BY s ORDER BY s",
        "SELECT id FROM t ORDER BY s, id",
        "SELECT id FROM t ORDER BY s DESC, id LIMIT 40",
        "SELECT DISTINCT s FROM t ORDER BY s",
        "SELECT id FROM t WHERE s LIKE 'row-015%'",
        &format!("SELECT id FROM t WHERE s = '{hit}'"),
        &format!("SELECT id FROM t WHERE s IN ('{hit}', '{miss}', 'nothing')"),
        &format!("SELECT id FROM t WHERE s || '' = '{hit}'"),
        "SELECT id, LENGTH(s), UPPER(s) FROM t WHERE id BETWEEN 145 AND 155 ORDER BY id",
        &format!("SELECT id FROM t WHERE s > '{miss}' ORDER BY id LIMIT 20"),
        "SELECT id FROM t WHERE n IN (148, 149, 150, 151, 152) ORDER BY id",
        "SELECT COUNT(*) FROM t WHERE s LIKE 'row-015%'",
        "SELECT SUBSTR(s, 1, 7), COUNT(*) FROM t GROUP BY SUBSTR(s, 1, 7) ORDER BY 1",
        "SELECT id, s FROM t WHERE id >= 149 AND id <= 151",
    ] {
        let healthy = sql.replace("FROM t", "FROM h");
        let from_t = db.query(sql).unwrap();
        let from_h = db.query(&healthy).unwrap();
        assert_eq!(from_t.len(), from_h.len(), "{sql}");
        assert_eq!(from_t, from_h, "{sql}");
    }
    assert_read_only(&db, "0000000001.sst");
    db.close().unwrap();
}

/// 超过 8 MiB 的段不整个读进内存: 文本列的点读走页缓存, 每次只读一小窗偏移。40 万行,
/// 把第 200000 个偏移挪到第 200001 个后面。
#[test]
fn a_large_segment_checks_the_offsets_before_a_page_cached_point_read() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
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
    db.close().unwrap();

    let files = segment_files(root, "t");
    assert_eq!(files.len(), 1, "precondition: one segment");
    let (path, original) = &files[0];
    assert!(
        original.len() > 8 * 1024 * 1024,
        "precondition: a lazily loaded segment"
    );
    let regions = text_regions(original, 1);
    let patched = with_offset(
        original,
        &regions,
        200_000,
        offset_of(original, &regions, 200_001) + 5,
    );
    std::fs::write(path, &patched).unwrap();

    let db = Database::open(root).unwrap();
    // 同一页里的几次点读: 第一次把偏移窗读进来, 后面的走缓存。
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 200002"),
        Some(value_of(200_002))
    );
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 200001"), None);
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 200000"), None);
    assert_eq!(text_of(&db, "SELECT s FROM t WHERE id = 199999"), None);
    assert_eq!(
        text_of(&db, "SELECT s FROM t WHERE id = 199998"),
        Some(value_of(199_998))
    );
    assert_eq!(
        ids_of(
            &db,
            "SELECT id FROM t WHERE s IS NULL AND n BETWEEN 199990 AND 200010"
        ),
        vec![199_999i64, 200_000, 200_001]
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s LIKE 'row-199999%'"),
        Vec::<i64>::new()
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s LIKE 'row-200001%'"),
        Vec::<i64>::new()
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE s LIKE 'row-200002%'"),
        vec![200_002]
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 400_000);
    let segment = path.file_name().unwrap().to_str().unwrap();
    assert_read_only(&db, segment);
    db.close().unwrap();
    assert_eq!(std::fs::read(path).unwrap(), patched);
}
