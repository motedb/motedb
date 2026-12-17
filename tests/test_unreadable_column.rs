//! 读不出来的列: 扫描式的 MATCH 与空间 KNN 报错; 合并 / 压缩中止, 旧段保留。
//!
//! 0.18.6 及以前:
//! * 空间 KNN 没有索引时逐段扫几何列, 读取器把读不出来的列当成"没有几何体" ——
//!   近邻查询返回 0 行, 照常成功。MATCH 的扫描同样是读不出来的段整段跳过, 只不过
//!   它多半先被下一条吃掉;
//! * 合并 / 压缩（checkpoint、VACUUM、自动压缩、ADD COLUMN 的回填）把读不出来的值按
//!   NULL 写进新段, 旧段随后回收 —— 一列的损坏经过一次 checkpoint 就成了永久的数据
//!   丢失, VACUUM 还返回成功。0.18.6 的 checkpoint 一律合并全部段, 所以读不出来的
//!   段活不过下一次 checkpoint;
//! * 列索引里指向文件之外的条目让读取 panic;
//! * `ALTER TABLE … ADD COLUMN` 靠一次合并把旧段改成新的宽度, 合并把读不出来的值写成
//!   NULL 之后照常报告成功。
//!
//! 测试直接改段文件（`columnar_ms/<表>/<id>.sst`）的列索引: 文件头之后每列一项
//! `(offset: u64, size: u64)`。期望值由测试自己写进去的行算出来。

use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const HEADER_SIZE: usize = 144;
const ENTRY_SIZE: usize = 16;
const TAG_TEXT: u8 = 4;
const TAG_SPATIAL: u8 = 6;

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

/// 每个段文件里 tag 为 `tag` 的那一列（表里只能有一列是这个类型）的列索引项, 改写成
/// `(offset, size)`。返回改写之前的文件内容。
fn set_column_entry(root: &Path, table: &str, tag: u8, offset: u64, size: u64) -> Files {
    let files = segment_files(root, table);
    assert!(!files.is_empty(), "no segment file for table {table}");
    let mut patched_files = Vec::new();
    for (path, bytes) in &files {
        let num_columns = u16::from_le_bytes([bytes[12], bytes[13]]) as usize;
        let cols: Vec<usize> = (0..num_columns).filter(|&i| bytes[14 + i] == tag).collect();
        assert_eq!(
            cols.len(),
            1,
            "{}: expected exactly one column with tag {tag}",
            path.display()
        );
        let at = HEADER_SIZE + cols[0] * ENTRY_SIZE;
        let mut patched = bytes.clone();
        patched[at..at + 8].copy_from_slice(&offset.to_le_bytes());
        patched[at + 8..at + 16].copy_from_slice(&size.to_le_bytes());
        std::fs::write(path, patched).unwrap();
        patched_files.push((path.clone(), bytes.clone()));
    }
    patched_files
}

fn restore(files: &Files) {
    for (path, bytes) in files {
        std::fs::write(path, bytes).unwrap();
    }
}

fn scalar(db: &Database, sql: &str) -> i64 {
    let rows = db.query(sql).unwrap();
    match rows[0][0] {
        Value::Integer(i) => i,
        ref other => panic!("{sql}: {other:?}"),
    }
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

fn column_count(db: &Database, sql: &str) -> usize {
    match db.execute(sql).unwrap().materialize().unwrap() {
        motedb::QueryResult::Select { columns, .. } => columns.len(),
        other => panic!("{sql}: {other:?}"),
    }
}

fn text_table(root: &Path, rows: i64) {
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    for i in 0..rows {
        let body = if i % 10 == 0 {
            "find me here"
        } else {
            "nothing to see"
        };
        db.execute(&format!("INSERT INTO t VALUES ({i}, '{body}')"))
            .unwrap();
    }
    db.checkpoint().unwrap();
    db.close().unwrap();
}

/// 没有 MATCH 索引时的扫描: 文本列读不出来就报错。此前读不出来的段整段跳过,
/// 命中的行少了, 查询照常成功。
#[test]
fn a_scan_based_match_reports_a_text_column_that_cannot_be_read() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    text_table(root, 1000);
    let sql = "SELECT id FROM t WHERE MATCH(body, 'find')";
    let expected: Vec<i64> = (0..=1000).step_by(10).collect();

    let originals = set_column_entry(root, "t", TAG_TEXT, 0, 0);
    let db = Database::open(root).unwrap();
    // 新写入的行在一个健康的段里: 读不出来的只有旧的那一段。
    for i in 1000..1010 {
        let body = if i % 10 == 0 {
            "find me here"
        } else {
            "nothing to see"
        };
        db.execute(&format!("INSERT INTO t VALUES ({i}, '{body}')"))
            .unwrap();
    }
    db.checkpoint().unwrap();
    let err = match db.query(sql) {
        Err(e) => e,
        Ok(rows) => panic!(
            "MATCH returned {} rows from a table with {} matches",
            rows.len(),
            expected.len()
        ),
    };
    assert!(
        err.to_string()
            .contains("the text column 'body' of table 't' cannot be read"),
        "{err}"
    );
    // 其它列照常可读。
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1010);

    // 损伤撤销之后, 命中的行一行不少。
    drop(db);
    restore(&originals);
    let db = Database::open(root).unwrap();
    assert_eq!(ids_of(&db, sql), expected);
}

/// 没有空间索引时的扫描: 几何列读不出来就报错。此前读取器把读不出来的列当成
/// "没有几何体", 近邻查询返回 0 行, 照常成功。
#[test]
fn a_scan_based_knn_reports_a_spatial_column_that_cannot_be_read() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let sql = "SELECT id FROM p WHERE ST_KNN_3D(c, 0, 0, 0, 5) ORDER BY id";
    {
        let db = Database::create(root).unwrap();
        db.execute("CREATE TABLE p (id INT PRIMARY KEY, c GEOMETRY)")
            .unwrap();
        for id in 0..300 {
            db.execute(&format!(
                "INSERT INTO p VALUES ({id}, POINT3D({id}, {id}, {id}))"
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let originals = set_column_entry(root, "p", TAG_SPATIAL, 0, 0);
    {
        let db = Database::open(root).unwrap();
        let err = match db.query(sql) {
            Err(e) => e,
            Ok(rows) => panic!(
                "ST_KNN_3D returned {rows:?} from a table whose spatial column cannot be read"
            ),
        };
        assert!(
            err.to_string()
                .contains("the spatial column 'c' of table 'p' cannot be read"),
            "{err}"
        );
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM p"), 300);
    }

    restore(&originals);
    let db = Database::open(root).unwrap();
    assert_eq!(ids_of(&db, sql), vec![0, 1, 2, 3, 4]);
}

/// 合并把旧段的值逐个读出来写进新段。读不出来的值以前按 NULL 写回, 旧段在合并之后
/// 回收 —— 一列的损坏经过一次 checkpoint 或 VACUUM 就成了永久丢失, VACUUM 还返回
/// 成功。现在合并在第一个读不出来的值处中止: 什么都不写, 旧段一个字节不变, VACUUM
/// 把原因报出来。
#[test]
fn a_merge_stops_at_a_value_that_cannot_be_read_and_keeps_the_old_segments() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    text_table(root, 1000);

    let originals = set_column_entry(root, "t", TAG_TEXT, 0, 0);
    let damaged = segment_files(root, "t");
    // checkpoint: 一小段尾巴不该让它重写整张表, 更不该把读不出来的值写成 NULL。
    let db = Database::open(root).unwrap();
    for i in 1000..1010 {
        db.execute(&format!("INSERT INTO t VALUES ({i}, 'tail {i}')"))
            .unwrap();
    }
    db.checkpoint().unwrap();
    let after_checkpoint = segment_files(root, "t");
    for (path, bytes) in &damaged {
        let now = after_checkpoint
            .iter()
            .find(|(p, _)| p == path)
            .unwrap_or_else(|| {
                panic!(
                    "the checkpoint replaced {} — the values it could not read are gone",
                    path.display()
                )
            });
        assert_eq!(now.1, *bytes, "{} was rewritten", path.display());
    }
    assert!(
        after_checkpoint.len() > damaged.len(),
        "precondition: a second segment, got {:?}",
        after_checkpoint
            .iter()
            .map(|(p, _)| p.display().to_string())
            .collect::<Vec<_>>()
    );

    // VACUUM: 合并中止, 报出原因, 文件一个字节不变。
    let err = match db.execute("VACUUM") {
        Err(e) => e,
        Ok(_) => panic!("VACUUM succeeded although it could not read a column of table t"),
    };
    let msg = err.to_string();
    assert!(
        msg.contains("the merge was stopped and the old segments were kept")
            && msg.contains("cannot be read"),
        "{msg}"
    );
    assert_eq!(segment_files(root, "t"), after_checkpoint);
    // 其它列照常可读。
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1010);
    assert_eq!(scalar(&db, "SELECT MAX(id) FROM t"), 1009);
    drop(db);

    // 损伤撤销之后值都还在, 合并也就能做了。
    restore(&originals);
    let db = Database::open(root).unwrap();
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE body LIKE 'nothing%'"),
        900
    );
    db.execute("VACUUM").unwrap();
    assert_eq!(
        segment_files(root, "t").len(),
        1,
        "VACUUM merged the segments"
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1010);
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE body LIKE 'tail%'"),
        10
    );
    db.close().unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE body LIKE 'nothing%'"),
        900
    );
}

/// 列索引里指向文件之外的条目: 那一列读不出来（报错或 NULL, 看路径）, 不 panic;
/// 其它列照常可读。
#[test]
fn a_column_entry_outside_the_file_is_an_error_not_a_panic() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    text_table(root, 300);

    let originals = set_column_entry(root, "t", TAG_TEXT, 0, u64::MAX);
    {
        let db = Database::open(root).unwrap();
        // SELECT 把读不出来的值当 NULL; 不能让整个进程崩掉。
        let rows = db.query("SELECT id, body FROM t WHERE id < 5").unwrap();
        assert_eq!(rows.len(), 5);
        assert!(rows.iter().all(|r| matches!(r[1], Value::Null)), "{rows:?}");
        assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
        let err = match db.query("SELECT id FROM t WHERE MATCH(body, 'find')") {
            Err(e) => e,
            Ok(rows) => panic!("MATCH returned {rows:?} from an unreadable column"),
        };
        assert!(err.to_string().contains("cannot be read"), "{err}");
    }

    restore(&originals);
    let db = Database::open(root).unwrap();
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE MATCH(body, 'find')"),
        (0..300).step_by(10).collect::<Vec<i64>>()
    );
}

/// `ALTER TABLE … ADD COLUMN` 靠一次合并把旧段改成新的宽度。合并中止时这条语句整体
/// 失败: 列没有加上, 表照常读写。
#[test]
fn alter_table_add_column_fails_as_a_whole_when_a_value_cannot_be_read() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    text_table(root, 300);
    let alter = "ALTER TABLE t ADD COLUMN c INT DEFAULT 7";

    let originals = set_column_entry(root, "t", TAG_TEXT, 0, 0);
    let db = Database::open(root).unwrap();
    let err = match db.execute(alter) {
        Err(e) => e,
        Ok(_) => panic!("{alter} succeeded although a column of table t cannot be read"),
    };
    assert!(
        err.to_string()
            .contains("the merge was stopped and the old segments were kept"),
        "{err}"
    );
    // 列没有加上; 表照常读写。
    assert_eq!(column_count(&db, "SELECT * FROM t WHERE id = 1"), 2);
    assert!(db.query("SELECT c FROM t").is_err());
    db.execute("INSERT INTO t VALUES (300, 'after the failed ALTER')")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    drop(db);

    // 损伤撤销之后同一条语句做得成, 旧的行拿到默认值。
    restore(&originals);
    let db = Database::open(root).unwrap();
    db.execute(alter).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE c = 7"), 301);
}
