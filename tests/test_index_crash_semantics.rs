//! 索引文件在崩溃之后的样子, 以及重开时怎么处理。
//!
//! 列索引和全文索引的倒排各是一个 B+ 树文件: 开头是页表（每页在文件里的偏移）, 后面是页。
//! 0.18.6 及更早重写这个文件是在原地做的 —— 先在新位置写下所有的页、把文件截短, 最后才写
//! 新的页表。写到一半被 kill, 留下的是"旧页表 + 新文件": 页表里的偏移指向文件末尾之外,
//! 或者落在最后一页的中途。这样的文件打开得出来（页表读得到）, 只是缺页:
//!
//! - 列索引靠"重开时按表重新灌一遍"自愈 —— 但表是空的时候没有东西可灌, 坏文件原样留着。
//!   回归矩阵里 `test_stability_round5` 偶发失败的就是这一种（第 0 轮、还没有确认的写入时
//!   被 kill）: `skipping corrupt page 1 during flush` 之后, 走列索引的查询一律报
//!   `Page 1 not found in page table`。
//! - 全文索引平时不按表重建, 只在"索引里的文档数与表的行数对不上"时重建。postings 缺页时
//!   两个数照样对得上, 于是 `MATCH` 一声不响地返回 0 行 —— 60 行里该有 12 行。
//!
//! 现在三处一起改: 打开时文件装不下页表里的页就报 Corruption（索引是从表派生的, 打开流程
//! 按"索引文件损坏"删掉重建）; 上一次不是正常关闭时列索引一律删掉重建; 重写改成先写旁边的
//! 临时文件、写完整再 rename 覆盖, 被 kill 只会留下旧文件或新文件。
//!
//! 这里把文件状态直接造出来, 不靠 kill 的时机碰运气。

use motedb::types::Value;
use motedb::Database;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

const ROWS: i64 = 60;

fn exec(db: &Database, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
}

fn ids(db: &Database, sql: &str) -> BTreeSet<i64> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| match r[0] {
            Value::Integer(i) => i,
            ref other => panic!("{other:?}"),
        })
        .collect()
}

/// 第 `i` 行（从 1 数）的 tag 是 `tag{i % 10}`
fn tag3_rows(up_to: i64) -> BTreeSet<i64> {
    (1..=up_to).filter(|i| i % 10 == 3).collect()
}

fn insert_rows(db: &Database, from: i64, up_to: i64) {
    for i in from..=up_to {
        exec(
            db,
            &format!("INSERT INTO s VALUES ({i}, 'tag{}', {i})", i % 10),
        );
    }
}

/// 经索引的查询（等值快路径、`query_by_column`、`COUNT(*)`）与不经索引的结果一致
fn check_column(db: &Database, up_to: i64, when: &str) {
    let want = tag3_rows(up_to);
    let got = ids(db, "SELECT id FROM s WHERE tag = 'tag3'");
    assert_eq!(got, want, "{when}: SELECT … WHERE tag = 'tag3'");
    let by_value = db
        .query_by_column("s", "tag", &Value::Text("tag3".into()))
        .unwrap_or_else(|e| panic!("{when}: query_by_column: {e}"));
    let mut by_value: BTreeSet<i64> = by_value.iter().map(|&r| r as i64).collect();
    by_value.retain(|id| (1..=up_to).contains(id));
    assert_eq!(by_value, want, "{when}: query_by_column");
    let count = match db
        .query("SELECT COUNT(*) FROM s WHERE tag = 'tag3'")
        .unwrap()[0][0]
    {
        Value::Integer(n) => n,
        ref other => panic!("{when}: {other:?}"),
    };
    assert_eq!(count, want.len() as i64, "{when}: COUNT(*)");
    let all = match db.query("SELECT COUNT(*) FROM s").unwrap()[0][0] {
        Value::Integer(n) => n,
        ref other => panic!("{when}: {other:?}"),
    };
    assert_eq!(all, up_to, "{when}: COUNT(*) of the table");
}

fn column_index_file(root: &Path) -> PathBuf {
    root.join("indexes").join("column_s_tag.idx")
}

fn postings_file(root: &Path) -> PathBuf {
    root.join("indexes")
        .join("text_t_body.fts.d")
        .join("postings.gbtree")
}

/// 页表有多长: `[len: u32 LE][superblock]`
fn superblock_len(bytes: &[u8]) -> usize {
    4 + u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize
}

fn truncate(path: &Path, to: u64) {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .truncate(false)
        .open(path)
        .unwrap();
    file.set_len(to).unwrap();
}

/// 表是空的、列索引文件只剩页表: 重开之后走列索引的查询照常（0 行）, 之后的写入也进索引。
/// 0.18.6: `Page 1 not found in page table`。
#[test]
fn a_column_index_file_cut_short_on_an_empty_table_is_rebuilt_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("c.mote");
    {
        let db = Database::create(&root).unwrap();
        exec(
            &db,
            "CREATE TABLE s (id INT PRIMARY KEY, tag TEXT, val INT)",
        );
        exec(&db, "CREATE INDEX s_tag ON s (tag) USING COLUMN");
        db.close().unwrap();
    }
    let path = column_index_file(&root);
    let bytes = std::fs::read(&path).unwrap();
    let sb_len = superblock_len(&bytes);
    assert!(
        bytes.len() > sb_len,
        "the index file has pages after its page table"
    );
    truncate(&path, sb_len as u64);

    let db = Database::open(&root).unwrap();
    check_column(&db, 0, "after reopen");
    insert_rows(&db, 1, ROWS);
    check_column(&db, ROWS, "after the writes");
    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    check_column(&db, ROWS, "after the next reopen");
    let _ = db.close();
}

/// 全文索引的倒排文件被截短 —— 只剩页表, 或者最后一页缺几个字节: 重开之后 `MATCH` 的结果
/// 与没有截短时相同。0.18.6: 不报错, 0 行。
#[test]
fn a_text_index_file_cut_short_does_not_lose_matches() {
    let build = |root: &Path| {
        let db = Database::create(root).unwrap();
        exec(
            &db,
            "CREATE TABLE t (id INT PRIMARY KEY, title TEXT, body TEXT, n INT)",
        );
        exec(&db, "CREATE TEXT INDEX t_body ON t (body)");
        for i in 0..ROWS {
            exec(
                &db,
                &format!(
                    "INSERT INTO t VALUES ({i}, 'title {i}', 'doc{i} word{} tail{}', {i})",
                    i % 5,
                    i % 3
                ),
            );
        }
        db.close().unwrap();
    };
    let query = "SELECT id FROM t WHERE MATCH(body, 'word1')";
    let with_limit = "SELECT id FROM t WHERE MATCH(body, 'word2') LIMIT 5";
    let with_count = "SELECT COUNT(*) FROM t WHERE MATCH(body, 'tail1')";

    // 没有截短的同一份数据
    let dir = tempfile::tempdir().unwrap();
    let reference = dir.path().join("r.mote");
    build(&reference);
    let db = Database::open(&reference).unwrap();
    let want = ids(&db, query);
    assert_eq!(want.len(), 12, "60 rows, every fifth holds word1");
    let want_limit = ids(&db, with_limit);
    let want_count = match db.query(with_count).unwrap()[0][0] {
        Value::Integer(n) => n,
        ref other => panic!("{other:?}"),
    };
    db.close().unwrap();

    for (what, cut_to) in [
        ("only the page table left", None),
        ("last page cut", Some(3usize)),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("t.mote");
        build(&root);
        let path = postings_file(&root);
        let bytes = std::fs::read(&path).unwrap();
        let sb_len = superblock_len(&bytes);
        assert!(bytes.len() > sb_len + 4 * cut_to.unwrap_or(0));
        truncate(
            &path,
            match cut_to {
                None => sb_len as u64,
                Some(n) => (bytes.len() - n) as u64,
            },
        );

        let db = Database::open(&root).unwrap();
        assert_eq!(ids(&db, query), want, "{what}: after reopen");
        assert_eq!(
            ids(&db, with_limit),
            want_limit,
            "{what}: LIMIT after reopen"
        );
        let count = match db.query(with_count).unwrap()[0][0] {
            Value::Integer(n) => n,
            ref other => panic!("{other:?}"),
        };
        assert_eq!(count, want_count, "{what}: COUNT after reopen");
        exec(
            &db,
            "INSERT INTO t VALUES (900001, 'x', 'doc900001 word1', 1)",
        );
        let mut after = want.clone();
        after.insert(900001);
        assert_eq!(ids(&db, query), after, "{what}: after a write");
        db.close().unwrap();
        let db = Database::open(&root).unwrap();
        assert_eq!(ids(&db, query), after, "{what}: after the next reopen");
        let _ = db.close();
    }
}

/// 库开着的时候全文索引的文件读不出来（磁盘故障、文件被截短）: 查询报错。此前快路径把索引的
/// 错误咽掉、退回通用路径, 通用路径求 WHERE 出错按"不满足条件"算 —— 返回的是 0 行。0.18.6: 0 行。
#[test]
fn a_text_index_that_cannot_be_read_is_an_error_not_zero_rows() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("x.mote");
    {
        let db = Database::create(&root).unwrap();
        exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, body TEXT, n INT)");
        exec(&db, "CREATE TEXT INDEX t_body ON t (body)");
        exec(&db, "INSERT INTO t VALUES (1, 'doc one', 1)");
        exec(&db, "INSERT INTO t VALUES (2, 'doc two', 2)");
        db.close().unwrap();
    }
    let db = Database::open(&root).unwrap();
    let path = postings_file(&root);
    let bytes = std::fs::read(&path).unwrap();
    truncate(&path, superblock_len(&bytes) as u64);
    for sql in [
        "SELECT id FROM t WHERE MATCH(body, 'doc')",
        "SELECT id FROM t WHERE MATCH(body, 'doc') LIMIT 1",
        "SELECT id FROM t WHERE MATCH(body, 'doc') AND n > 0",
        "SELECT id FROM t WHERE MATCH(body, 'doc') AND n > 100",
    ] {
        let err = db
            .query(sql)
            .err()
            .unwrap_or_else(|| panic!("{sql}: a query over an unreadable index must fail"));
        assert!(
            format!("{err}").contains("IO error") || format!("{err}").contains("corrupt"),
            "{sql}: {err}"
        );
    }
    // 不经全文索引的查询照常
    assert_eq!(
        ids(&db, "SELECT id FROM t WHERE n >= 1"),
        BTreeSet::from([1, 2])
    );
    let _ = db.close();
}

/// 页表比 128 KiB 的保留区还长的列索引（100 万行、两万多个页）: 建好之后再写、checkpoint、重开、
/// 再关。重开时列索引按表重新灌一遍（`bulk_load`）, 0.18.6 在这一步沿用旧的页表 —— 新树的页数
/// 比旧表短, 多出来的项按新文件的位置整体挪过, 指着的不再是页; 下一次刷盘读到它们时报
/// `skipping corrupt page … bad content_len`, 解析内部页时越界 panic。
#[test]
fn a_column_index_whose_page_table_outgrows_its_reserve_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("big.mote");
    let insert = |db: &Database, from: usize, to: usize| {
        for start in (from..to).step_by(20_000) {
            let values: Vec<String> = (start..(start + 20_000).min(to))
                .map(|i| format!("({}, 'c{}', {})", i + 1, i % 1_000, i % 50_000))
                .collect();
            exec(db, &format!("INSERT INTO b VALUES {}", values.join(",")));
        }
    };
    let count = |db: &Database| match db.query("SELECT COUNT(*) FROM b WHERE n = 7").unwrap()[0][0]
    {
        Value::Integer(n) => n,
        ref other => panic!("{other:?}"),
    };

    let db = Database::create(&root).unwrap();
    exec(&db, "CREATE TABLE b (id INT PRIMARY KEY, cat TEXT, n INT)");
    insert(&db, 0, 1_000_000);
    exec(&db, "CREATE INDEX b_cat ON b (cat) USING COLUMN");
    exec(&db, "CREATE INDEX b_n ON b (n) USING COLUMN");
    // 建索引之后的写入: 叶子分裂, 页数变了
    insert(&db, 1_000_000, 1_100_000);
    db.checkpoint().unwrap();
    assert_eq!(count(&db), 22);

    let bytes = std::fs::read(root.join("indexes").join("column_b_cat.idx")).unwrap();
    let pages = page_table_len(&bytes);
    assert!(
        pages > 16 * 1024,
        "{pages} pages: the page table is longer than its 128 KiB reserve"
    );

    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    assert_eq!(count(&db), 22, "after reopen");
    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    assert_eq!(count(&db), 22, "after the next reopen");
    let _ = db.close();
}

/// 页表里有几项: `SuperBlock` 是定长序列化 —— magic / version / 根页号 / 下一个页号 / 键长共
/// 28 字节, 然后是 `Vec<u64>`: 先是 8 字节的长度, 每页再 8 字节。长度就写在它自己的那 8 字节
/// 里, 不用管文件头后面还跟着什么（0.18.7 起: 条目数、溢出页位图）
fn page_table_len(bytes: &[u8]) -> usize {
    u64::from_le_bytes(bytes[32..40].try_into().unwrap()) as usize
}

fn child(db_path: &PathBuf) {
    let db = Database::create(db_path).unwrap();
    exec(
        &db,
        "CREATE TABLE s (id INT PRIMARY KEY, tag TEXT, val INT)",
    );
    insert_rows(&db, 1, ROWS);
    exec(&db, "CREATE INDEX s_tag ON s (tag) USING COLUMN");
    // 再写几行: 索引里有建索引之后补进去的条目
    insert_rows(&db, ROWS + 1, ROWS + 5);
    println!("ready");
    let mut out = std::io::stdout();
    let _ = out.flush();
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// 上一次不是正常关闭（kill -9）时, 列索引文件不可信: 页表完好、页可能已经是新旧的混合
/// （页里不存页号, 打开的时候认不出来）。这里把页清零来造出这种文件, 重开之后索引照旧按表重建。
#[test]
fn after_an_unclean_shutdown_column_indexes_are_rebuilt_from_the_table() {
    let exe = std::env::current_exe().unwrap();
    if let Some(p) = std::env::var_os("MOTEDB_IDX_CRASH_CHILD_DB") {
        child(&p.into());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("k.mote");
    let mut cmd = Command::new(&exe);
    let mut child = cmd
        .env("MOTEDB_IDX_CRASH_CHILD_DB", &root)
        .args([
            "--exact",
            "after_an_unclean_shutdown_column_indexes_are_rebuilt_from_the_table",
            "--nocapture",
            "--test-threads=1",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // 测试进程自己的输出在 "test <名字> ... " 那一行之后 —— 读到 ready 为止
    let mut said = String::new();
    {
        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            said.push_str(&line);
            if line.contains("ready") {
                break;
            }
        }
    }
    assert!(
        said.contains("ready"),
        "the child did not finish its setup; it said {said:?}"
    );
    child.kill().unwrap();
    let _ = child.wait();
    assert!(
        !root.join(".clean_close").exists(),
        "killed: no clean-close marker"
    );

    // 页表留着, 页清零
    let path = column_index_file(&root);
    let mut bytes = std::fs::read(&path).unwrap();
    let sb_len = superblock_len(&bytes);
    assert!(bytes.len() > sb_len);
    bytes[sb_len..].fill(0);
    std::fs::write(&path, &bytes).unwrap();

    let db = Database::open(&root).unwrap();
    check_column(&db, ROWS + 5, "after reopen");
    insert_rows(&db, ROWS + 6, ROWS + 15);
    check_column(&db, ROWS + 15, "after more writes");
    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    check_column(&db, ROWS + 15, "after the next reopen");
    let _ = db.close();
}
