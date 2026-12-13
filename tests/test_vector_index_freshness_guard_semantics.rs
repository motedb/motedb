//! 向量索引新鲜度护栏: "该在索引里却不在的行"怎么数
//!
//! 0.18.6 的护栏拿"各段行数之和 − 索引里的向量数"当这个数。没有向量的行永远入不了
//! 图, 墓碑和被 UPDATE / DELETE 盖住的旧版本又各算一行 —— 表里一有这类行（10% 的行
//! emb 是 NULL、删掉或改掉 5% 的行）, 每条向量查询都判索引不新鲜: 退回全表暴力扫, 再
//! 触发一次后台全量重建。重建期间拿着索引的写锁, 其间到达的查询和单行写入都等它。
//! `WHERE KNN_SEARCH(…)` 则是另一头: 只要索引存在就用它, 缺的行在结果里直接不出现。
//!
//! 这里用索引目录里的文件（名字、大小、修改时间、inode）和 `vector_index_len` 观察
//! 后台重建: 查询过一轮之后, 索引不该被重写、也不该被换成空的。索引真的缺行时（写
//! 路径喂索引失败就是这个样子）, 查询不能少给行, 缺的行要在后台补回来。
//!
//! 另一类"该在索引里却不在"其实是入不了图的行: 向量含 NaN（索引的量化拒收）。护栏
//! 同样不该把它们算作缺口; 建图也不该被它们拖垮 —— 0.18.6 里入口点直接取扫描到的
//! 第一行, 第一行的向量含 NaN 时 `CREATE VECTOR INDEX` 报
//! `Failed to get medoid vector`。
//!
//! `MOTE_VEC_INDEX_MIN_ROWS=1` 让这个规模的表也走向量图（默认门槛 20,000 行只为了
//! 让小表走更快的暴力扫; 护栏的算法与表的规模无关）。

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::Value;
use motedb::MoteDB;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

const N: i64 = 600;
/// 查询轮询多久, 期间索引不能被重写
const WATCH: Duration = Duration::from_secs(3);

fn open() -> (tempfile::TempDir, Arc<MoteDB>, PathBuf) {
    std::env::set_var("MOTE_VEC_INDEX_MIN_ROWS", "1");
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("g.mote");
    let db = Arc::new(MoteDB::create(&path).unwrap());
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, emb VECTOR(4))");
    let index_dir = path.join("indexes").join("vector_vi");
    (dir, db, index_dir)
}

fn exec(db: &Arc<MoteDB>, sql: &str) -> motedb::QueryResult {
    let stmt = Parser::new(Lexer::new(sql).tokenize().unwrap())
        .parse()
        .unwrap();
    // 与 `Database::execute(sql)` 同一条执行路径（流式入口）; 这里直接拿着
    // `Arc<MoteDB>` 是因为要用行级 API `delete_vector`
    QueryExecutor::new(db.clone())
        .execute_streaming_ref(&stmt)
        .unwrap()
        .materialize()
        .unwrap()
}

fn ids(db: &Arc<MoteDB>, sql: &str) -> Vec<i64> {
    let mut out: Vec<i64> = match exec(db, sql) {
        motedb::QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                other => panic!("not an id: {other:?}"),
            })
            .collect(),
        other => panic!("unexpected: {other:?}"),
    };
    out.sort_unstable();
    out
}

/// 第 `i` 行的向量: 4 个分量由 id 经 SplitMix64 派生, 散在 [-1, 1) 里。同一个 id 永远
/// 是同一个向量, 自己离自己是 0; 随机向量上图搜索找得到每一行（一条直线上的点不是:
/// 600 行里偶尔有一行拿自己的向量查不到）。
fn emb(i: i64) -> String {
    let mut z = (i as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    let out: Vec<String> = (0..4)
        .map(|_| {
            z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut x = z;
            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            x ^= x >> 31;
            format!("{:.4}", (x >> 40) as f64 / 16_777_216.0 - 1.0)
        })
        .collect();
    format!("[{}]", out.join(", "))
}

/// 带向量的行（`null_at` 之外的行）
fn vector_rows(null_at: impl Fn(i64) -> bool) -> Vec<i64> {
    (0..N).filter(|i| !null_at(*i)).collect()
}

/// 多行 INSERT, 每条 100 行
fn insert(db: &Arc<MoteDB>, null_at: impl Fn(i64) -> bool) {
    let values: Vec<String> = (0..N)
        .map(|i| {
            if null_at(i) {
                format!("({i}, NULL)")
            } else {
                format!("({i}, '{}')", emb(i))
            }
        })
        .collect();
    for chunk in values.chunks(100) {
        exec(db, &format!("INSERT INTO t VALUES {}", chunk.join(", ")));
    }
}

fn create_index(db: &Arc<MoteDB>) {
    exec(db, "CREATE VECTOR INDEX vi ON t (emb)");
}

/// `id` 的 row_id
fn row_ids(db: &Arc<MoteDB>) -> Vec<(i64, u64)> {
    let mut out: Vec<(i64, u64)> = db
        .scan_table_rows_streaming("t")
        .unwrap()
        .map(|r| {
            let (rid, row) = r.unwrap();
            match &row[0] {
                Value::Integer(i) => (*i, rid),
                other => panic!("not an id: {other:?}"),
            }
        })
        .collect();
    out.sort_unstable();
    out
}

/// 入口点走得到的全部行: 查询点离数据很远, 搜索会把走得到的行都走一遍
fn reachable(db: &Arc<MoteDB>) -> Vec<i64> {
    ids(
        db,
        "SELECT id FROM t WHERE KNN_SEARCH(emb, [9000000, 18000000, 27000000, 1], 1000000)",
    )
}

/// 离 `emb` 最近的行
fn nearest(db: &Arc<MoteDB>, vector: &str) -> i64 {
    ids(
        db,
        &format!("SELECT id FROM t ORDER BY emb <-> '{vector}' LIMIT 1"),
    )[0]
}

/// 一轮查询: 三种写法各查一次, 每种都该把查询向量自己那一行排在最前
fn probe(db: &Arc<MoteDB>, i: i64) {
    assert_eq!(nearest(db, &emb(i)), i, "ORDER BY emb <-> q LIMIT 1");
    assert_eq!(
        ids(
            db,
            &format!("SELECT id FROM t WHERE KNN_SEARCH(emb, '{}', 1)", emb(i))
        ),
        vec![i],
        "WHERE KNN_SEARCH(emb, q, 1)"
    );
    assert_eq!(
        ids(
            db,
            &format!(
                "SELECT id FROM t WHERE emb <-> '{}' < 0.01 ORDER BY id LIMIT 3",
                emb(i)
            )
        ),
        vec![i],
        "WHERE emb <-> q < 0.01"
    );
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    name: String,
    len: u64,
    modified: SystemTime,
    inode: u64,
}

fn walk(dir: &Path, prefix: &str, out: &mut Vec<FileStamp>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = format!("{prefix}{}", entry.file_name().to_string_lossy());
        let meta = entry.metadata().unwrap();
        if meta.is_dir() {
            walk(&entry.path(), &format!("{name}/"), out);
            continue;
        }
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            meta.ino()
        };
        #[cfg(not(unix))]
        let inode = 0;
        out.push(FileStamp {
            name,
            len: meta.len(),
            modified: meta.modified().unwrap(),
            inode,
        });
    }
}

/// 索引目录里每个文件的 (名字, 大小, 修改时间, inode)
fn fingerprint(dir: &Path) -> Vec<FileStamp> {
    let mut out = Vec::new();
    walk(dir, "", &mut out);
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// `after` 相对 `before` 多出、少掉或重写过的第一个文件
fn rewritten(before: &[FileStamp], after: &[FileStamp]) -> Option<String> {
    fn stamp<'a>(list: &'a [FileStamp], name: &str) -> Option<&'a FileStamp> {
        list.iter().find(|f| f.name == name)
    }
    before
        .iter()
        .chain(after)
        .map(|f| f.name.as_str())
        .find(|name| match (stamp(before, name), stamp(after, name)) {
            (Some(a), Some(b)) => a.len != b.len || a.inode != b.inode || b.modified > a.modified,
            _ => true,
        })
        .map(str::to_string)
}

/// 查询 `WATCH` 这么久（拿 `probe_ids` 轮着查）: 索引不能被换成空的（后台重建一开始
/// 就把它换掉）, 索引目录里的文件也不能被重写（重建结束时的落盘）
fn assert_no_rebuild(
    db: &Arc<MoteDB>,
    index_dir: &Path,
    built: usize,
    what: &str,
    probe_ids: &[i64],
) {
    // 文件系统的时间戳有粗有细: 先让"之前"和"之后"落在不同的刻度里
    std::thread::sleep(Duration::from_millis(1100));
    let before = fingerprint(index_dir);
    let started = Instant::now();
    let mut queries = 0;
    while started.elapsed() < WATCH {
        for &i in probe_ids.iter().take(7) {
            probe(db, i);
            queries += 1;
        }
        assert_eq!(
            db.vector_index_len("vi"),
            Some(built),
            "{what}: the index was swapped out for a background rebuild after {queries} queries"
        );
        if let Some(file) = rewritten(&before, &fingerprint(index_dir)) {
            panic!("{what}: '{file}' in the index directory was rewritten after {queries} queries");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// 等后台重建把索引补全。重建是分几步落盘的（先写向量、建图、再写图）, 索引大小先
/// 到位、文件还在写 —— 所以要等到目录里的文件 500 ms 内不再变才算完。
fn wait_for_rebuild(db: &Arc<MoteDB>, index_dir: &Path, before: &[FileStamp], want: usize) {
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut quiet_since: Option<(Instant, Vec<FileStamp>)> = None;
    loop {
        let complete = db.vector_index_len("vi") == Some(want);
        let now = fingerprint(index_dir);
        if complete && rewritten(before, &now).is_some() {
            match &quiet_since {
                Some((since, seen)) if rewritten(seen, &now).is_none() => {
                    if since.elapsed() >= Duration::from_millis(500) {
                        return;
                    }
                }
                _ => quiet_since = Some((Instant::now(), now.clone())),
            }
        }
        assert!(
            Instant::now() < deadline,
            "no background rebuild: the index still holds {:?}, wanted {want}",
            db.vector_index_len("vi")
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn null_vectors_do_not_make_the_index_stale() {
    let (_dir, db, index_dir) = open();
    // 每 10 行一个没有向量的行
    let null_at = |i: i64| i % 10 == 0;
    insert(&db, null_at);
    create_index(&db);
    assert_eq!(db.vector_index_len("vi"), Some(540));
    let want = vector_rows(null_at);

    assert_no_rebuild(
        &db,
        &index_dir,
        540,
        "10% of the rows have no vector",
        &want,
    );
    assert_eq!(
        reachable(&db),
        want,
        "every row with a vector, none without"
    );
}

#[test]
fn single_row_deletes_do_not_make_the_index_stale() {
    let (_dir, db, index_dir) = open();
    let none = |_| false;
    insert(&db, none);
    create_index(&db);
    // 逐行 DELETE: 表里留下墓碑, 索引里少 60 个向量
    for i in (0..N).step_by(10) {
        exec(&db, &format!("DELETE FROM t WHERE id = {i}"));
    }
    assert_eq!(db.vector_index_len("vi"), Some(540));
    let want = vector_rows(|i| i % 10 == 0);

    assert_no_rebuild(
        &db,
        &index_dir,
        540,
        "a tenth of the rows deleted one by one",
        &want,
    );
    assert_eq!(
        reachable(&db),
        want,
        "deleted rows are gone, the rest stay reachable"
    );
}

#[test]
fn single_row_updates_do_not_make_the_index_stale() {
    let (_dir, db, index_dir) = open();
    let none = |_| false;
    insert(&db, none);
    create_index(&db);
    // 逐行 UPDATE 换向量: 表里多出 60 个盖住旧版本的新条目, 索引里还是 600 个
    for i in (0..N).step_by(10) {
        exec(
            &db,
            &format!("UPDATE t SET emb = '{}' WHERE id = {i}", emb(i + 10_000)),
        );
    }
    assert_eq!(db.vector_index_len("vi"), Some(600));
    let untouched = vector_rows(|i| i % 10 == 0);

    assert_no_rebuild(
        &db,
        &index_dir,
        600,
        "a tenth of the rows updated one by one",
        &untouched,
    );
    assert_eq!(reachable(&db), vector_rows(none));
    // 新向量查得到、旧向量查不到
    for i in (0..N).step_by(10) {
        assert_eq!(nearest(&db, &emb(i + 10_000)), i);
    }
    assert_ne!(nearest(&db, &emb(0)), 0);
}

/// 把 `ids` 对应的行从索引里摘掉（行留在表里）
fn drop_from_index(db: &Arc<MoteDB>, ids: &[i64]) {
    for (_, rid) in row_ids(db).into_iter().filter(|(i, _)| ids.contains(i)) {
        assert!(db.delete_vector(rid, "vi").unwrap());
    }
}

#[test]
fn rows_missing_from_the_index_are_still_returned_and_rebuilt() {
    let (_dir, db, index_dir) = open();
    let none = |_| false;
    insert(&db, none);
    create_index(&db);
    assert_eq!(db.vector_index_len("vi"), Some(600));
    let want = vector_rows(none);
    // 行还在表里, 只是从索引里摘掉 —— 写路径喂索引失败之后就是这个样子
    let removed: Vec<i64> = (0..N).step_by(10).collect();
    drop_from_index(&db, &removed);
    assert_eq!(db.vector_index_len("vi"), Some(540));
    let before = fingerprint(&index_dir);

    // 十分之一的行不在索引里: 查询走精确扫, 不能少给行（第一条查询顺带触发后台重建）
    for i in &removed {
        probe(&db, *i);
    }
    assert_eq!(reachable(&db), want);
    // 缺的行由后台重建补回来, 之后索引是完整的
    wait_for_rebuild(&db, &index_dir, &before, 600);
    assert_eq!(reachable(&db), want);

    // 同样的 60 行再摘一次: 索引里的向量数、喂索引失败的次数都与上一次重建时相同 ——
    // 再建一次结果一样, 不建。查询照旧走精确扫, 行不少。（摘行本身会往图文件里追加
    // 记录, 所以"之前"的快照在摘完之后取。）
    drop_from_index(&db, &removed);
    assert_eq!(db.vector_index_len("vi"), Some(540));
    let settled = fingerprint(&index_dir);
    for i in &removed {
        probe(&db, *i);
    }
    assert_eq!(reachable(&db), want);
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(
        db.vector_index_len("vi"),
        Some(540),
        "no rebuild for a state a rebuild already ran for"
    );
    if let Some(file) = rewritten(&settled, &fingerprint(&index_dir)) {
        panic!("no rebuild for a state a rebuild already ran for: '{file}' was rewritten");
    }

    // 索引大小一变（再摘 10 行）就再建一次, 把缺的行补齐
    let more: Vec<i64> = (1..100).step_by(10).collect();
    drop_from_index(&db, &more);
    assert_eq!(db.vector_index_len("vi"), Some(530));
    let before = fingerprint(&index_dir);
    let _ = nearest(&db, &emb(1));
    wait_for_rebuild(&db, &index_dir, &before, 600);
    assert_eq!(reachable(&db), want);
    assert_no_rebuild(&db, &index_dir, 600, "after the rebuild", &want);
}

#[derive(Clone, Copy)]
enum Emb {
    Vector,
    Nan,
}

/// 多行 INSERT, 每条 100 行; 第 `i` 行的 emb 由 `kind(i)` 定
fn insert_with(db: &Arc<MoteDB>, kind: impl Fn(i64) -> Emb) {
    let values: Vec<String> = (0..N)
        .map(|i| match kind(i) {
            Emb::Vector => format!("({i}, '{}')", emb(i)),
            Emb::Nan => format!("({i}, '[nan, 1, 2, 3]')"),
        })
        .collect();
    for chunk in values.chunks(100) {
        exec(db, &format!("INSERT INTO t VALUES {}", chunk.join(", ")));
    }
}

const NAN_AT: fn(i64) -> Emb = |i| if i % 10 == 0 { Emb::Nan } else { Emb::Vector };
const EVERY_TENTH: fn(i64) -> bool = |i| i % 10 == 0;

#[test]
fn create_index_succeeds_when_the_first_row_has_a_nan_vector() {
    let (_dir, db, index_dir) = open();
    // 第 0 行（扫描到的第一行）含 NaN, 每 10 行一个
    insert_with(&db, NAN_AT);
    create_index(&db);
    assert_eq!(
        db.vector_index_len("vi"),
        Some(540),
        "NaN vectors stay out of the index"
    );
    let want = vector_rows(EVERY_TENTH);

    assert_no_rebuild(
        &db,
        &index_dir,
        540,
        "10% of the rows have NaN vectors",
        &want,
    );
    assert_eq!(
        reachable(&db),
        want,
        "every row with a usable vector, none with NaN"
    );
}

#[test]
fn multi_row_insert_with_nan_rows_into_an_indexed_table() {
    let (_dir, db, index_dir) = open();
    create_index(&db);
    insert_with(&db, NAN_AT);
    assert_eq!(db.vector_index_len("vi"), Some(540));
    let want = vector_rows(EVERY_TENTH);

    assert_no_rebuild(
        &db,
        &index_dir,
        540,
        "NaN vectors in a multi-row INSERT",
        &want,
    );
    assert_eq!(reachable(&db), want);
}

#[test]
fn nan_vectors_written_one_row_at_a_time_are_settled_by_one_rebuild() {
    let (_dir, db, index_dir) = open();
    insert_with(&db, |_| Emb::Vector);
    create_index(&db);
    assert_eq!(db.vector_index_len("vi"), Some(600));
    // 逐行写入喂索引时失败（量化拒收）: 行在表里, 不在索引里。60 行新插入 + 60 行改成 NaN
    for i in 0..60 {
        exec(
            &db,
            &format!("INSERT INTO t VALUES ({}, '[nan, 1, 2, 3]')", 9000 + i),
        );
        exec(
            &db,
            &format!("UPDATE t SET emb = '[nan, 1, 2, 3]' WHERE id = {i}"),
        );
    }
    assert_eq!(db.vector_index_len("vi"), Some(540));
    let want: Vec<i64> = (60..N).collect();
    let before = fingerprint(&index_dir);
    // 查询不能少给行（这一段走精确扫）; 缺的行由一次后台重建收尾（第一条查询触发）:
    // 之后 120 行 NaN 归为"入不了图", 索引不再被判成不新鲜
    assert_eq!(reachable(&db), want);
    wait_for_rebuild(&db, &index_dir, &before, 540);
    assert_no_rebuild(
        &db,
        &index_dir,
        540,
        "NaN rows written one at a time, after the rebuild",
        &want,
    );
    assert_eq!(reachable(&db), want);
}

#[test]
fn a_nan_vector_fixed_later_goes_back_into_the_index() {
    let (_dir, db, index_dir) = open();
    insert_with(&db, |_| Emb::Vector);
    create_index(&db);
    for i in 0..60 {
        exec(
            &db,
            &format!("UPDATE t SET emb = '[nan, 1, 2, 3]' WHERE id = {i}"),
        );
    }
    let want: Vec<i64> = (60..N).collect();
    let before = fingerprint(&index_dir);
    let _ = reachable(&db);
    wait_for_rebuild(&db, &index_dir, &before, 540);
    assert_eq!(reachable(&db), want);

    // 改回正常的向量: 行回到索引里, 不再算入不了图的
    for i in 0..30 {
        exec(
            &db,
            &format!("UPDATE t SET emb = '{}' WHERE id = {i}", emb(i)),
        );
    }
    assert_eq!(db.vector_index_len("vi"), Some(570));
    let mut probe_ids = want.clone();
    probe_ids.extend(0..30);
    assert_no_rebuild(
        &db,
        &index_dir,
        570,
        "NaN vectors replaced by usable ones",
        &probe_ids,
    );
    for i in 0..30 {
        assert_eq!(nearest(&db, &emb(i)), i);
    }
    // 删掉一行入不了图的: 表和"该有的"一起少
    exec(&db, "DELETE FROM t WHERE id = 59");
    assert_no_rebuild(
        &db,
        &index_dir,
        570,
        "an unindexable row deleted",
        &probe_ids,
    );
}
