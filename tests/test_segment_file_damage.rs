//! 段文件损坏: 头部、页脚、列索引、压缩数据不是写入时的样子, 读取器怎么做。
//!
//! 0.18.6 及以前:
//! * 头部和页脚里的数没有人看 —— 列数超过头部放得下的, 打开数据库时在切片上 panic,
//!   带着整个进程; 列的类型标签不认识的, 被 `transmute` 成一个不存在的枚举值（debug
//!   构建里进程直接中止）; 行号表落在文件外面的, 那一声不响地跳过的那一段;
//! * 解压失败当成功: 压缩后的字节原样交给解码器 —— Snappy 压缩的空间列成了没有几何体
//!   的列, 没有索引的近邻查询返回 0 行、照常成功; 报出来的原因也是错的（"段太短"）;
//! * 点读只按整个文件划界: 列索引项短了一截的列, 读到的是邻列的字节;
//! * 向量列的维数读出来就按它分配 —— 一个损坏的维数能换来一次巨大的分配; 整列解码
//!   的两条路（扫描、没有索引的近邻）遇上它只是把这一段跳过;
//! * 打不开的段一声不响地跳过: 行消失、没有任何记录; 那一段里有的主键还能再插一次,
//!   文件修好放回去之后新行顶掉了原来那一行; `ADD COLUMN` 照常成功, 放回去之后
//!   `COUNT(*)` 是 0 而按键查得到行; `DROP TABLE` 之后那个文件还留在目录里。
//!
//! 现在打不开的段记在表上: `doctor()` 报告（FAIL）, 文件原样留着, 表不收新行、不建
//! 索引、不加列, 忘记行的合并不做 —— 把文件修好放回去, 一切照旧; 把文件删掉, 就是
//! 放弃它的行。
//!
//! 测试直接改段文件（`columnar_ms/<表>/<id>.sst`）。布局: 144 字节的文件头（列数在
//! 第 12–13 字节, 列类型标签从第 14 字节起）, 每列一项 `(offset: u64, size: u64)` 的
//! 列索引, 列数据, 行号表, 20 字节的页脚（行号表偏移在第 8–15 字节）。

use motedb::database::doctor::{DoctorCheck, DoctorReport, DoctorStatus};
use motedb::types::Value;
use motedb::{DBConfig, Database};
use std::path::{Path, PathBuf};

#[path = "common/mod.rs"]
mod common;
use tempfile::TempDir;

const HEADER_SIZE: usize = 144;
const ENTRY_SIZE: usize = 16;
const FOOTER_SIZE: usize = 20;

type Files = Vec<(PathBuf, Vec<u8>)>;

/// 表的段文件, 按路径排序。
fn segment_files(root: &Path, table: &str) -> Files {
    // 0.18.8 的写盘端给段文件带了校验和: 这里要改文件的字节, 先把文件改回 0.18.7 的样子。
    common::segment_files_as_written_before_checksums(root, table)
}

/// 段文件里第 `col` 列的列索引项 `(offset, size)`。
fn entry_of(bytes: &[u8], col: usize) -> (usize, usize) {
    let at = HEADER_SIZE + col * ENTRY_SIZE;
    let offset = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()) as usize;
    let size = u64::from_le_bytes(bytes[at + 8..at + 16].try_into().unwrap()) as usize;
    (offset, size)
}

fn set_entry(bytes: &[u8], col: usize, offset: usize, size: usize) -> Vec<u8> {
    let mut patched = bytes.to_vec();
    let at = HEADER_SIZE + col * ENTRY_SIZE;
    patched[at..at + 8].copy_from_slice(&(offset as u64).to_le_bytes());
    patched[at + 8..at + 16].copy_from_slice(&(size as u64).to_le_bytes());
    patched
}

/// 第 `col` 列的数据起点（列索引项的 offset）到文件末尾; 列数据的第一个字节是压缩
/// 标志。
fn payload_of(bytes: &[u8], col: usize) -> (usize, &[u8]) {
    let (offset, size) = entry_of(bytes, col);
    (offset, &bytes[offset..offset + size])
}

fn restore(files: &[(PathBuf, Vec<u8>)]) {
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

/// `doctor()` 里名字以 `prefix` 开头的那一项。
fn check_of<'a>(report: &'a DoctorReport, prefix: &str) -> Option<&'a DoctorCheck> {
    report.checks.iter().find(|c| c.name == prefix)
}

fn failed_check(db: &Database, name: &str) -> DoctorCheck {
    let report = db.doctor();
    let check = check_of(&report, name)
        .unwrap_or_else(|| panic!("doctor does not report `{name}`: {:?}", report.checks));
    assert_eq!(check.status, DoctorStatus::Fail, "{}", check.detail);
    check.clone()
}

fn file_name(path: &Path) -> String {
    path.file_name().unwrap().to_string_lossy().into_owned()
}

/// `(id INT PRIMARY KEY, a INT, b INT, c INT)`, `rows` 行: a = 10000 + id, b = 20000 + id,
/// c = 30000 + id。一段。
fn int_table(root: &Path, rows: i64) {
    let db = Database::create(root).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT)")
        .unwrap();
    insert_ints(&db, 0, rows);
    db.checkpoint().unwrap();
    db.close().unwrap();
    assert_eq!(
        segment_files(root, "t").len(),
        1,
        "precondition: one segment"
    );
}

fn insert_ints(db: &Database, from: i64, to: i64) {
    for id in from..to {
        db.execute(&format!(
            "INSERT INTO t VALUES ({id}, {}, {}, {})",
            10000 + id,
            20000 + id,
            30000 + id
        ))
        .unwrap();
    }
}

/// 在子进程里跑 `mode`（`seed` / `seed_del` / `wal`, 见 `segment_damage_child_mode`）,
/// 不关库就退出 —— 留在 WAL 里的行由下一次打开重放。
fn run_child(root: &Path, mode: &str) {
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("segment_damage_child_mode")
        .arg("--exact")
        .env("MOTEDB_SEGMENT_DAMAGE_CHILD_DIR", root)
        .env("MOTEDB_SEGMENT_DAMAGE_CHILD_MODE", mode)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(child.success(), "child mode `{mode}` failed");
}

/// 两段: 老的一段 1000 行（id 0..1000）已经在盘上, 新的一小段 100 行（id 1000..1100）
/// 还在 WAL 里 —— 下一次打开重放时落成第二段。（不走 checkpoint: 0.18.6 的 checkpoint
/// 会把两段并成一段。）所以调用方先对老的那一段下手, 再打开。
fn two_segment_table(root: &Path) {
    run_child(root, "seed");
    let files = segment_files(root, "t");
    assert_eq!(
        files.len(),
        1,
        "precondition: one segment on disk, the second batch is in the WAL; got {:?}",
        files.iter().map(|(p, _)| file_name(p)).collect::<Vec<_>>()
    );
}

/// 头部说有 5000 列。此前打开数据库时在切片上 panic。
fn break_header_column_count(bytes: &[u8]) -> Vec<u8> {
    let mut patched = bytes.to_vec();
    patched[12..14].copy_from_slice(&5000u16.to_le_bytes());
    patched
}

/// 页脚说行号表在文件外面。0.18.6 把这一段一声不响地跳过: 表像是空的, 什么也不报。
fn break_row_map_offset(bytes: &[u8]) -> Vec<u8> {
    let mut patched = bytes.to_vec();
    let at = patched.len() - FOOTER_SIZE + 8;
    patched[at..at + 8].copy_from_slice(&(bytes.len() as u64 * 4).to_le_bytes());
    patched
}

fn assert_refused<T>(result: motedb::Result<T>, what: &str) {
    let err = match result {
        Err(e) => e,
        Ok(_) => panic!("{what} succeeded on a table with a segment that cannot be opened"),
    };
    assert!(
        err.to_string().contains("cannot be opened"),
        "{what}: {err}"
    );
}

/// 头部描述的列数超过头部放得下的: 段打不开, 数据库照常打开, `doctor()` 报告它, 表里
/// 的行不见了这件事有记录; 表不收新行; 文件一个字节不动; 修好放回去一切照旧。
#[test]
fn a_header_that_describes_more_columns_than_it_holds_is_an_error_not_a_crash() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 300);
    let files = segment_files(root, "t");
    let (path, original) = &files[0];
    let damaged = break_header_column_count(original);
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    let check = failed_check(&db, "table.t.segments");
    assert!(
        check.detail.contains("describes 5000 columns") && check.detail.contains("0000000001.sst"),
        "{}",
        check.detail
    );
    assert_eq!(db.doctor().worst(), DoctorStatus::Fail);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 0);
    assert_refused(db.execute("INSERT INTO t VALUES (1, 1, 1, 1)"), "INSERT");
    assert_refused(db.execute("CREATE INDEX t_a ON t(a)"), "CREATE INDEX");
    assert_eq!(std::fs::read(path).unwrap(), damaged);

    db.close().unwrap();
    assert_eq!(std::fs::read(path).unwrap(), damaged);
    assert_eq!(segment_files(root, "t").len(), 1);

    // 修好放回去: 行都在, 表照常收新行, doctor 不再有事可报。
    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    assert!(check_of(&db.doctor(), "table.t.segments").is_none());
    assert_eq!(db.doctor().worst(), DoctorStatus::Pass);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    assert_eq!(
        scalar(&db, "SELECT b FROM t WHERE id = 7"),
        20007,
        "the rows are the ones that were written"
    );
    db.execute("INSERT INTO t VALUES (300, 1, 1, 1)").unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 301);
    db.close().unwrap();
}

/// 列的类型标签不是写入器会写的字节。此前被 `transmute` 成一个不存在的枚举值。
#[test]
fn an_unknown_column_type_tag_is_not_turned_into_a_column() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 300);
    let files = segment_files(root, "t");
    let (path, original) = &files[0];
    let mut damaged = original.clone();
    assert_eq!(
        damaged[14 + 2],
        0,
        "precondition: column 2 is an integer column"
    );
    damaged[14 + 2] = 200;
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    let check = failed_check(&db, "table.t.segments");
    assert!(
        check
            .detail
            .contains("column 2 of the segment has an unknown type tag 200"),
        "{}",
        check.detail
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 0);
    assert_refused(db.execute("INSERT INTO t VALUES (1, 1, 1, 1)"), "INSERT");
    assert_refused(db.execute("VACUUM"), "VACUUM");
    drop(db);

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT c FROM t WHERE id = 42"), 30042);
}

/// 页脚说行号表在文件外面。此前打开数据库时在切片上 panic。
#[test]
fn a_row_map_outside_the_file_is_an_error_not_a_crash() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 300);
    let files = segment_files(root, "t");
    let (path, original) = &files[0];
    let mut damaged = original.clone();
    let at = damaged.len() - FOOTER_SIZE + 8;
    damaged[at..at + 8].copy_from_slice(&(original.len() as u64 * 4).to_le_bytes());
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    let check = failed_check(&db, "table.t.segments");
    assert!(
        check.detail.contains("lies outside the file"),
        "{}",
        check.detail
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 0);
    drop(db);

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
}

/// 共享只读打开: 报错里说出是哪张表的哪个段。
#[test]
fn a_shared_read_only_open_names_the_table_and_the_segment() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 50);
    let files = segment_files(root, "t");
    std::fs::write(&files[0].0, break_header_column_count(&files[0].1)).unwrap();

    let err = match Database::open_shared_readonly(root) {
        Err(e) => e,
        Ok(_) => panic!("shared read-only open accepted a segment it cannot read"),
    };
    let msg = err.to_string();
    assert!(
        msg.contains("table 't'") && msg.contains("0000000001.sst cannot be opened"),
        "{msg}"
    );
}

/// compact 模式的文本列是一个 zstd 帧。帧头坏了: 此前解压失败当成功, 压缩后的字节被
/// 当成偏移和字符串读出来 —— 乱码, 不报错。现在那一列读不出来: 扫描按 NULL, 合并中止。
#[test]
fn a_compressed_text_column_that_does_not_decompress_is_not_read_as_strings() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let mut config = DBConfig::for_testing();
    config.compact_storage = true;
    {
        let db = Database::create_with_config(root, config).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, body TEXT)")
            .unwrap();
        for i in 0..1000 {
            db.execute(&format!(
                "INSERT INTO t VALUES ({i}, 'the body of row {i}, written out in full')"
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let files = segment_files(root, "t");
    let (path, original) = &files[0];
    let (offset, payload) = payload_of(original, 1);
    assert_eq!(
        payload[0], 2,
        "precondition: the text column is one zstd frame"
    );
    assert_eq!(
        &payload[1..5],
        &[0x28, 0xB5, 0x2F, 0xFD],
        "a zstd frame magic"
    );
    let mut damaged = original.clone();
    damaged[offset + 1..offset + 5].copy_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    let rows = db.query("SELECT id, body FROM t WHERE id < 3").unwrap();
    assert_eq!(rows.len(), 3);
    for row in &rows {
        assert!(
            matches!(row[1], Value::Null),
            "the compressed bytes came back as a value: {row:?}"
        );
    }
    assert_eq!(scalar(&db, "SELECT COUNT(body) FROM t"), 0);
    assert_eq!(scalar(&db, "SELECT MAX(id) FROM t"), 999);

    // 合并读不出那个值: 中止, 什么都不写, VACUUM 把原因报出来。
    for i in 1000..1010 {
        db.execute(&format!("INSERT INTO t VALUES ({i}, 'tail {i}')"))
            .unwrap();
    }
    db.checkpoint().unwrap();
    let before = segment_files(root, "t");
    let err = match db.execute("VACUUM") {
        Err(e) => e,
        Ok(_) => panic!("VACUUM succeeded on a column it cannot decode"),
    };
    let msg = err.to_string();
    assert!(
        msg.contains("the merge was stopped and the old segments were kept")
            && msg.contains("do not decode"),
        "{msg}"
    );
    assert_eq!(segment_files(root, "t"), before);
    drop(db);

    restore(&[(path.clone(), original.clone())]);
    let db = Database::open(root).unwrap();
    assert_eq!(
        scalar(
            &db,
            "SELECT COUNT(*) FROM t WHERE body LIKE 'the body of row%'"
        ),
        1000
    );
    db.execute("VACUUM").unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1010);
}

/// 默认模式的空间列是 Snappy 压缩的。压缩流被截断: 此前剩下的字节被当成几何体读出来
/// —— 错的位置, 不报错, 近邻查询照常给出答案。现在读不出来: 近邻查询报错, 点读是 NULL。
#[test]
fn a_spatial_column_whose_compressed_bytes_are_cut_is_not_read_as_geometries() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let knn = "SELECT id FROM p WHERE ST_KNN_3D(loc, 0, 0, 0, 5) ORDER BY id";
    {
        let db = Database::create(root).unwrap();
        db.execute("CREATE TABLE p (id INT PRIMARY KEY, loc GEOMETRY)")
            .unwrap();
        for i in 0..300 {
            db.execute(&format!(
                "INSERT INTO p VALUES ({i}, POINT3D({i}, {}, 3.0))",
                i * 2
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let files = segment_files(root, "p");
    let (path, original) = &files[0];
    let (_, payload) = payload_of(original, 1);
    assert_eq!(
        payload[0], 1,
        "precondition: the spatial column is Snappy-compressed"
    );
    let (offset, size) = entry_of(original, 1);
    std::fs::write(path, set_entry(original, 1, offset, size / 2)).unwrap();

    let db = Database::open(root).unwrap();
    let err = match db.query(knn) {
        Err(e) => e,
        Ok(rows) => panic!("ST_KNN_3D answered {rows:?} from bytes that are not geometries"),
    };
    assert!(
        err.to_string()
            .contains("the spatial column 'loc' of table 'p' cannot be read"),
        "{err}"
    );
    let rows = db.query("SELECT loc FROM p WHERE id = 5").unwrap();
    assert!(
        matches!(rows[0][0], Value::Null),
        "the cut compressed bytes came back as a geometry: {:?}",
        rows[0][0]
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM p"), 300);
    drop(db);

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(ids_of(&db, knn), vec![0, 1, 2, 3, 4]);
}

/// 列索引项短了一截的整数列: 此前点读越过这一项, 读的是邻列的字节 —— 一个错的数,
/// 不报错。现在读不出来（NULL）; 其它列照常。
#[test]
fn a_short_integer_column_is_not_read_from_the_next_column() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 300);
    let files = segment_files(root, "t");
    let (path, original) = &files[0];
    // 这一项挪到本列数据的末尾、只剩 10 个字节: 之后的读都落进邻列 c 的字节里。
    let (next_offset, _) = entry_of(original, 3);
    let damaged = set_entry(original, 2, next_offset - 10, 10);
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    for id in [0i64, 7, 150, 299] {
        let rows = db
            .query(&format!("SELECT a, b, c FROM t WHERE id = {id}"))
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Integer(10000 + id), "{id}");
        assert!(
            matches!(rows[0][1], Value::Null),
            "id {id}: column b read the bytes of its neighbour: {:?}",
            rows[0][1]
        );
        assert_eq!(rows[0][2], Value::Integer(30000 + id), "{id}");
    }
    let rows = db.query("SELECT b FROM t ORDER BY id LIMIT 50").unwrap();
    assert!(rows.iter().all(|r| matches!(r[0], Value::Null)), "{rows:?}");
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    assert_eq!(
        scalar(&db, "SELECT SUM(c) FROM t"),
        (30000..30300).sum::<i64>()
    );
    drop(db);

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(
        scalar(&db, "SELECT SUM(b) FROM t"),
        (20000..20300).sum::<i64>()
    );
}

/// 列索引项短了一截的文本列: 同上。此前条目之外的字节照读（这里碰巧还是原来的值,
/// 条目挪了地方就是邻列的字符串）; 现在读不出来。
#[test]
fn a_short_text_column_is_not_read_beyond_its_entry() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, s TEXT, note TEXT)")
            .unwrap();
        for i in 0..300 {
            db.execute(&format!(
                "INSERT INTO t VALUES ({i}, 'first-{i}', 'second column of row {i}')"
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let files = segment_files(root, "t");
    let (path, original) = &files[0];
    // 这一项只剩 20 个字节: 之后的所有读都在它的条目之外。
    let (offset, _) = entry_of(original, 1);
    let damaged = set_entry(original, 1, offset, 20);
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    for id in [0i64, 1, 77, 299] {
        let rows = db
            .query(&format!("SELECT s, note FROM t WHERE id = {id}"))
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(
            matches!(rows[0][0], Value::Null),
            "id {id}: column s read the bytes of its neighbour: {:?}",
            rows[0][0]
        );
        match &rows[0][1] {
            Value::Text(note) => assert_eq!(&**note, format!("second column of row {id}")),
            other => panic!("{id}: {other:?}"),
        }
    }
    drop(db);

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    let rows = db.query("SELECT s FROM t WHERE id = 77").unwrap();
    match &rows[0][0] {
        Value::Text(s) => assert_eq!(&**s, "first-77"),
        other => panic!("{other:?}"),
    }
}

/// 向量列的维数存在数据里, 没有校验和。此前读出来就按它解: 一列 65535 维的零向量,
/// 行数多时是一次巨大的分配。现在先按它核对长度: 对不上就是读不出来。
#[test]
fn a_vector_column_with_a_corrupt_dimension_is_not_read_as_zero_vectors() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        db.execute("CREATE TABLE v (id INT PRIMARY KEY, emb VECTOR(4))")
            .unwrap();
        for i in 0..200 {
            db.execute(&format!(
                "INSERT INTO v VALUES ({i}, [{i}.5, {}.25, 3.0, -1.0])",
                i * 2
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let files = segment_files(root, "v");
    let (path, original) = &files[0];
    let (offset, _) = entry_of(original, 1);
    let (_, payload) = payload_of(original, 1);
    assert_eq!(payload[0], 0, "precondition: the column is stored raw");
    let null_bytes = 200usize.div_ceil(8);
    assert_eq!(
        &payload[1 + null_bytes..1 + null_bytes + 2],
        &[4, 0],
        "dimension 4"
    );
    let mut damaged = original.clone();
    damaged[offset + 1 + null_bytes..offset + 1 + null_bytes + 2]
        .copy_from_slice(&65535u16.to_le_bytes());
    std::fs::write(path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    // 没有索引的近邻: 报错。此前整列按 65535 维解码, 近邻是按零向量算的。
    let err = match db.query("SELECT id FROM v ORDER BY emb <-> [0.0, 0.0, 0.0, 1.0] LIMIT 3") {
        Err(e) => e,
        Ok(rows) => panic!("KNN answered {rows:?} from a column whose dimension nobody wrote"),
    };
    assert!(
        err.to_string()
            .contains("the vector column 'emb' of table 'v' cannot be read"),
        "{err}"
    );
    // 扫描走的整列解码同样读不出来。
    let rows = db.query("SELECT emb FROM v ORDER BY id LIMIT 2").unwrap();
    assert!(rows.iter().all(|r| matches!(r[0], Value::Null)), "{rows:?}");
    assert_eq!(scalar(&db, "SELECT COUNT(emb) FROM v"), 0);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM v"), 200);
    for id in [0i64, 5, 199] {
        let rows = db
            .query(&format!("SELECT emb FROM v WHERE id = {id}"))
            .unwrap();
        assert!(
            matches!(rows[0][0], Value::Null),
            "id {id}: the column came back with a dimension nobody wrote: {:?}",
            rows[0][0]
        );
    }
    drop(db);

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    let rows = db.query("SELECT emb FROM v WHERE id = 5").unwrap();
    match &rows[0][0] {
        Value::Vector(v) => assert_eq!(&*v.0, &[5.5, 10.25, 3.0, -1.0][..]),
        other => panic!("{other:?}"),
    }
}

/// 表里有一段打不开: `doctor()` 报告它; 健康的段照常可读; 表不收新行（INSERT /
/// UPDATE / DELETE）, 不建索引, 不加列, 忘记行的合并不做（VACUUM 报错）; 两个文件一个
/// 字节不动。此前除了 doctor 没有报告, 这些都照常成功。
#[test]
fn a_table_with_a_segment_that_cannot_be_opened_takes_no_new_rows_and_forgets_nothing() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    two_segment_table(root);
    let files = segment_files(root, "t");
    let (old_path, old_original) = files[0].clone();
    let old_damaged = break_row_map_offset(&old_original);
    std::fs::write(&old_path, &old_damaged).unwrap();

    let db = Database::open(root).unwrap();
    let files = segment_files(root, "t");
    assert_eq!(
        files.len(),
        2,
        "the replayed batch is the second segment; got {:?}",
        files.iter().map(|(p, _)| file_name(p)).collect::<Vec<_>>()
    );
    let (new_path, new_original) = files[1].clone();
    let check = failed_check(&db, "table.t.segments");
    assert!(
        check.detail.contains("0000000001.sst") && check.detail.contains("takes no new rows"),
        "{}",
        check.detail
    );
    // 新的那一段照常可读。
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE id < 1003"),
        vec![1000, 1001, 1002]
    );
    assert_eq!(scalar(&db, "SELECT b FROM t WHERE id = 1050"), 21050);

    assert_refused(db.execute("INSERT INTO t VALUES (2000, 1, 1, 1)"), "INSERT");
    assert_refused(db.execute("UPDATE t SET a = 0 WHERE id = 1050"), "UPDATE");
    assert_refused(db.execute("DELETE FROM t WHERE id = 1050"), "DELETE");
    assert_refused(db.execute("CREATE INDEX t_a ON t(a)"), "CREATE INDEX");
    assert_refused(
        db.execute("ALTER TABLE t ADD COLUMN d INT"),
        "ALTER TABLE ADD COLUMN",
    );
    let err = match db.execute("VACUUM") {
        Err(e) => e,
        Ok(_) => panic!("VACUUM forgot rows of a segment it cannot read"),
    };
    assert!(
        err.to_string()
            .contains("the merge was stopped and the old segments were kept")
            && err.to_string().contains("0000000001.sst cannot be opened"),
        "{err}"
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 100);
    assert_eq!(std::fs::read(&old_path).unwrap(), old_damaged);
    assert_eq!(std::fs::read(&new_path).unwrap(), new_original);

    db.close().unwrap();
    assert_eq!(std::fs::read(&old_path).unwrap(), old_damaged);
    assert_eq!(std::fs::read(&new_path).unwrap(), new_original);

    // 修好放回去: 1100 行都在, 表照常收新行, 合并也就能做了。
    std::fs::write(&old_path, &old_original).unwrap();
    let db = Database::open(root).unwrap();
    assert!(check_of(&db.doctor(), "table.t.segments").is_none());
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1100);
    assert_eq!(scalar(&db, "SELECT c FROM t WHERE id = 3"), 30003);
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1)").unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1101);
    db.execute("VACUUM").unwrap();
    assert_eq!(segment_files(root, "t").len(), 1);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1101);
    db.close().unwrap();
}

/// 表在盘上只有一段、它打不开: 一段都没加载。"不加列"此前是重写老段的那一次合并说的 ——
/// 没有段可合并, `ADD COLUMN … NOT NULL DEFAULT 7` 照常成功; 文件修好放回去, 那些行的新列
/// 是 `NULL`。现在加列之前先问, 与别的写同一句话（两条出路）; 登记项不动; 文件放回去之后
/// 加列, 老的行拿到默认值。
#[test]
fn add_column_is_refused_when_no_segment_of_the_table_can_be_opened() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 40);
    let files = segment_files(root, "t");
    let (path, original) = files[0].clone();
    let damaged = break_row_map_offset(&original);
    std::fs::write(&path, &damaged).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 0);
    failed_check(&db, "table.t.segments");
    let err = match db.execute("ALTER TABLE t ADD COLUMN d INT NOT NULL DEFAULT 7") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("ADD COLUMN ran on a table none of whose segments can be opened"),
    };
    for part in ["0000000001.sst", "ADD COLUMN", "FORGET MISSING SEGMENTS"] {
        assert!(err.contains(part), "{part}: {err}");
    }
    assert!(
        db.query("SELECT d FROM t").is_err(),
        "the column a refused ADD COLUMN named is in the table"
    );
    db.close().unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), damaged);

    // 修好放回去: 那一列不在; 这时加列, 老的行拿到默认值。
    std::fs::write(&path, &original).unwrap();
    let db = Database::open(root).unwrap();
    assert!(check_of(&db.doctor(), "table.t.segments").is_none());
    assert!(db.query("SELECT d FROM t").is_err());
    db.execute("ALTER TABLE t ADD COLUMN d INT NOT NULL DEFAULT 7")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 40);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE d = 7"), 40);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE d IS NULL"), 0);
    db.close().unwrap();
}

/// 关库、删掉文件、重开: `doctor()` 如实报告清单里还记着它, 表不收新行 —— 丢失的行里可能
/// 有同样的主键, 0.18.7 上这样的 INSERT 被接受。了结它（0.18.8:
/// `ALTER TABLE t FORGET MISSING SEGMENTS`, 见 `test_missing_segment_settlement`）之后报告里
/// 不再有了, 表照常读写。
#[test]
fn a_segment_whose_file_is_removed_is_reported_until_it_is_given_up() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    two_segment_table(root);
    let files = segment_files(root, "t");
    std::fs::remove_file(&files[0].0).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(segment_files(root, "t").len(), 1, "the replayed batch");
    let check = failed_check(&db, "table.t.segments");
    assert!(
        check.detail.contains("0000000001.sst") && check.detail.contains("missing"),
        "{}",
        check.detail
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 100);
    let err = match db.execute("INSERT INTO t VALUES (2000, 1, 1, 1)") {
        Err(e) => e.to_string(),
        Ok(_) => panic!("INSERT into a table with a missing segment was accepted"),
    };
    assert!(
        err.contains("0000000001.sst") && err.contains("FORGET MISSING SEGMENTS"),
        "{err}"
    );
    db.execute("ALTER TABLE t FORGET MISSING SEGMENTS").unwrap();
    assert!(check_of(&db.doctor(), "table.t.segments").is_none());
    db.execute("INSERT INTO t VALUES (2000, 1, 1, 1)").unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 101);
    assert_eq!(scalar(&db, "SELECT MAX(id) FROM t"), 2000);
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 101);
    assert_eq!(scalar(&db, "SELECT a FROM t WHERE id = 2000"), 1);
    db.close().unwrap();
}

/// DROP TABLE 把打不开的那个文件也带走。此前它留在目录里。
#[test]
fn drop_table_removes_a_segment_file_it_cannot_open() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 50);
    let files = segment_files(root, "t");
    std::fs::write(&files[0].0, break_row_map_offset(&files[0].1)).unwrap();

    let db = Database::open(root).unwrap();
    db.execute("DROP TABLE t").unwrap();
    assert!(
        !files[0].0.exists(),
        "DROP TABLE left {} behind",
        files[0].0.display()
    );
    // 同名的空表可以重建, 而且照常写。
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 1)").unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1);
    assert!(check_of(&db.doctor(), "table.t.segments").is_none());
    db.close().unwrap();
}

/// 损坏之前提交、还在 WAL 里的行, 重开时照常放回表里 —— 表不收新行, 说的是新行。
#[test]
fn committed_wal_rows_are_replayed_into_a_table_with_a_damaged_segment() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 300);

    run_child(root, "wal");

    let files = segment_files(root, "t");
    assert_eq!(files.len(), 1, "the child flushed more than it should have");
    std::fs::write(&files[0].0, break_row_map_offset(&files[0].1)).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(
        ids_of(&db, "SELECT id FROM t"),
        vec![300, 301, 302, 303, 304]
    );
    assert_eq!(scalar(&db, "SELECT c FROM t WHERE id = 302"), 30302);
    failed_check(&db, "table.t.segments");
    assert_refused(db.execute("INSERT INTO t VALUES (400, 1, 1, 1)"), "INSERT");
    db.close().unwrap();
}

/// 表不收新行的原因。0.18.6 上这样的 INSERT 被接受 —— 那一行在打不开的那一段里, 表里
/// 看不见; 把文件修好放回去, 原来那一行被新行顶掉, 没有任何报错。
#[test]
fn an_insert_of_a_key_that_lives_in_a_damaged_segment_does_not_replace_the_row() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    int_table(root, 300);
    let files = segment_files(root, "t");
    let (path, original) = &files[0];
    std::fs::write(path, break_row_map_offset(original)).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 0);
    assert_refused(
        db.execute("INSERT INTO t VALUES (7, 1, 1, 1)"),
        "INSERT of a key that is in the damaged segment",
    );
    db.close().unwrap();

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    assert_eq!(scalar(&db, "SELECT a FROM t WHERE id = 7"), 10007);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 300);
    db.close().unwrap();
}

/// 老的一段里有 0..1000, 新的一小段里是删掉前 5 行的墓碑; 老的那一段打不开。忘记行的
/// 合并（`VACUUM`）没有读到那一段里的版本 —— 报错, 什么都不写（0.18.6 上它照常成功）。
/// 把文件修好放回去, 删掉的 5 行还是删掉的。
#[test]
fn a_merge_does_not_forget_a_delete_a_row_in_a_damaged_segment_still_needs() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    run_child(root, "seed_del");
    let files = segment_files(root, "t");
    assert_eq!(files.len(), 1, "the deletes are in the WAL");
    let (path, original) = &files[0];
    std::fs::write(path, break_row_map_offset(original)).unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(segment_files(root, "t").len(), 2, "the replayed tombstones");
    let vacuum_ok = db.execute("VACUUM").is_ok();
    db.close().unwrap();

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    let deleted = ids_of(&db, "SELECT id FROM t WHERE id < 5");
    let count = scalar(&db, "SELECT COUNT(*) FROM t");
    assert!(
        !vacuum_ok && deleted.is_empty(),
        "VACUUM succeeded = {vacuum_ok}; rows with id < 5 after the file was put back: \
         {deleted:?} (count {count})"
    );
    assert_eq!(count, 995);
    db.close().unwrap();
}

/// 四种索引都不在打不开的段上建: 现在建出来的索引不认识那一段的行, 文件修好放回去
/// 之后也搜得到它们之前不会报错。修好放回去之后再建, 每一种都认得全部的行。
#[test]
fn no_index_is_built_over_a_table_with_a_damaged_segment() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    {
        let db = Database::create(root).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, body TEXT, loc GEOMETRY, emb VECTOR(4))")
            .unwrap();
        for i in 0..300 {
            let body = if i % 10 == 0 {
                "find me here"
            } else {
                "nothing to see"
            };
            db.execute(&format!(
                "INSERT INTO t VALUES ({i}, '{body}', POINT3D({i}, {i}, 0), [{i}.0, 1.0, 0.0, 0.0])"
            ))
            .unwrap();
        }
        db.checkpoint().unwrap();
        db.close().unwrap();
    }
    let files = segment_files(root, "t");
    let (path, original) = &files[0];
    std::fs::write(path, break_row_map_offset(original)).unwrap();

    let db = Database::open(root).unwrap();
    assert_refused(
        db.execute("CREATE TEXT INDEX t_body ON t(body)"),
        "CREATE TEXT INDEX",
    );
    assert_refused(
        db.execute("CREATE SPATIAL INDEX t_loc ON t(loc)"),
        "CREATE SPATIAL INDEX",
    );
    assert_refused(
        db.execute("CREATE VECTOR INDEX t_emb ON t(emb)"),
        "CREATE VECTOR INDEX",
    );
    db.close().unwrap();

    std::fs::write(path, original).unwrap();
    let db = Database::open(root).unwrap();
    db.execute("CREATE TEXT INDEX t_body ON t(body)").unwrap();
    db.execute("CREATE SPATIAL INDEX t_loc ON t(loc)").unwrap();
    db.execute("CREATE VECTOR INDEX t_emb ON t(emb)").unwrap();
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE MATCH(body, 'find')"),
        (0..300).step_by(10).collect::<Vec<i64>>()
    );
    assert_eq!(
        ids_of(&db, "SELECT id FROM t WHERE ST_KNN_3D(loc, 0, 0, 0, 3)"),
        vec![0, 1, 2]
    );
    db.close().unwrap();
}

/// 子进程入口（`MOTEDB_SEGMENT_DAMAGE_CHILD_MODE`）: `seed` 建表、写 1000 行、
/// checkpoint、再写 100 行; `seed_del` 同上, 但第二批是删掉 5 行; `wal` 往已有的表里写
/// 5 行。都不关库就退出。
#[test]
fn segment_damage_child_mode() {
    let Ok(dir) = std::env::var("MOTEDB_SEGMENT_DAMAGE_CHILD_DIR") else {
        return; // normal suite run — not a child invocation
    };
    let root = PathBuf::from(dir);
    let mode = std::env::var("MOTEDB_SEGMENT_DAMAGE_CHILD_MODE").unwrap();
    let db = match mode.as_str() {
        "seed" | "seed_del" => {
            let db = Database::create(&root).unwrap();
            db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT)")
                .unwrap();
            insert_ints(&db, 0, 1000);
            db.checkpoint().unwrap();
            db
        }
        "wal" => Database::open(&root).unwrap(),
        other => panic!("unknown child mode `{other}`"),
    };
    match mode.as_str() {
        // 1,000 rows on disk, then five deletes in the WAL
        "seed_del" => {
            db.execute("DELETE FROM t WHERE id < 5").unwrap();
        }
        _ => {
            let first = if mode == "seed" { 1000 } else { 300 };
            insert_ints(&db, first, first + if mode == "seed" { 100 } else { 5 });
        }
    }
    // No close, no flush: what a crash leaves behind is the WAL.
    std::process::exit(0);
}
