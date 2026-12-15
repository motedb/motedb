//! 全文索引落盘的体积, 以及词位置信息的新格式（0.18.7）。
//!
//! 0.18.6 及更早: 每个 (词, 文档) 的位置记录固定 10 字节, 并且按词存成一整块值; 一个词在
//! 语料里出现 100 次以上, 这一块就超过 B 树的 1 KB 溢出阈值, 被存成整整一页（4 KB）。
//! 另外 B 树每写一次带大值的页都为其中的值再写一条溢出链, 旧链从不回收。实测 2 万篇
//! 文档（文本 8.9 MB）的索引是 43 MB —— 倒排表本身只有 3 MB。
//!
//! 现在: 位置记录是 varint（常见情形 3 字节）, flush 只保留还连着叶子的溢出页。旧格式的
//! 段落照旧读得出 —— 升级前后 flush 的段落可以在同一块里混着放。

use motedb::types::Value;
use motedb::Database;
use std::collections::BTreeSet;
use std::path::Path;

const DOCS: usize = 4_000;
const VOCAB: usize = 2_000;

fn rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    match db.execute(sql).unwrap().materialize().unwrap() {
        motedb::QueryResult::Select { rows, .. } => rows,
        other => panic!("unexpected: {other:?}"),
    }
}

fn ids(db: &Database, sql: &str) -> BTreeSet<i64> {
    rows(db, sql)
        .into_iter()
        .map(|r| match r[0] {
            Value::Integer(i) => i,
            ref o => panic!("{o:?}"),
        })
        .collect()
}

fn dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    let entries = match std::fs::read_dir(path) {
        Ok(e) => e,
        Err(_) => return 0,
    };
    for e in entries.flatten() {
        if e.path().is_dir() {
            total += dir_size(&e.path());
        } else {
            total += e.metadata().map(|m| m.len()).unwrap_or(0);
        }
    }
    total
}

/// 第 `doc` 篇: 80 个词, 词号偏向小号（类 Zipf）。每个词在整套语料里平均出现
/// 160 次 —— 旧格式下每个词的位置块 1.6 KB, 正好落在"一整页"那一档。
fn doc_text(doc: usize) -> Vec<String> {
    let mut rng = (doc as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..80)
        .map(|_| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let r = (rng % 1_000_000) as f64 / 1_000_000.0;
            format!("w{}", ((r * r) * VOCAB as f64) as usize)
        })
        .collect()
}

fn corpus() -> Vec<Vec<String>> {
    (0..DOCS).map(doc_text).collect()
}

fn build(db: &Database, docs: &[Vec<String>], from: usize) {
    for (i, words) in docs.iter().enumerate().skip(from) {
        db.execute(&format!(
            "INSERT INTO d VALUES ({}, '{}')",
            i,
            words.join(" ")
        ))
        .unwrap()
        .materialize()
        .unwrap();
    }
}

/// 逐篇按位置找相邻的词对（与索引无关的参照）
fn docs_with_phrase(docs: &[Vec<String>], a: &str, b: &str) -> BTreeSet<i64> {
    docs.iter()
        .enumerate()
        .filter(|(_, words)| words.windows(2).any(|w| w[0] == a && w[1] == b))
        .map(|(i, _)| i as i64)
        .collect()
}

fn docs_with_word(docs: &[Vec<String>], a: &str) -> BTreeSet<i64> {
    docs.iter()
        .enumerate()
        .filter(|(_, words)| words.iter().any(|w| w == a))
        .map(|(i, _)| i as i64)
        .collect()
}

fn check(db: &Database, docs: &[Vec<String>], live: usize) {
    let live: Vec<Vec<String>> = docs[..live].to_vec();
    // 相邻对取自第一篇的第 10、11 个词; 反过来的那一对多半只出现在别的篇里
    let a = doc_text(0)[10].clone();
    let b = doc_text(0)[11].clone();
    let got = ids(
        db,
        &format!("SELECT id FROM d WHERE MATCH(content, '\"{a} {b}\"')"),
    );
    assert_eq!(got, docs_with_phrase(&live, &a, &b), "phrase '{a} {b}'");
    let got = ids(
        db,
        &format!("SELECT id FROM d WHERE MATCH(content, '\"{b} {a}\"')"),
    );
    assert_eq!(got, docs_with_phrase(&live, &b, &a), "phrase '{b} {a}'");
    // 顺序无关的 MATCH: 两个词都在的文档
    let got = ids(
        db,
        &format!("SELECT id FROM d WHERE MATCH(content, '{a} AND {b}')"),
    );
    let want: BTreeSet<i64> = docs_with_word(&live, &a)
        .intersection(&docs_with_word(&live, &b))
        .copied()
        .collect();
    assert_eq!(got, want, "MATCH '{a} AND {b}'");
    let got = ids(db, &format!("SELECT id FROM d WHERE MATCH(content, '{a}')"));
    assert_eq!(got, docs_with_word(&live, &a), "MATCH '{a}'");
}

#[test]
fn the_index_on_disk_is_about_the_size_of_the_text() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("fts.mote")).unwrap();
    db.execute("CREATE TABLE d (id INT PRIMARY KEY, content TEXT)")
        .unwrap()
        .materialize()
        .unwrap();
    let docs = corpus();
    build(&db, &docs, 0);
    let text_bytes: usize = docs.iter().map(|w| w.join(" ").len()).sum();
    db.execute("CREATE TEXT INDEX ft ON d(content)")
        .unwrap()
        .materialize()
        .unwrap();
    check(&db, &docs, DOCS);
    db.checkpoint().unwrap();
    db.close().unwrap();

    let root = dir.path().join("fts.mote");
    let index_bytes = dir_size(&root.join("indexes"));
    eprintln!("text {text_bytes} bytes, index {index_bytes} bytes");
    assert!(
        index_bytes as usize <= 2 * text_bytes,
        "the text is {text_bytes} bytes, its index is {index_bytes} bytes"
    );

    // 重开: 查询结果与关库前相同; 再写一批、checkpoint、关库、再开, 也相同
    let db = Database::open(&root).unwrap();
    check(&db, &docs, DOCS);
    let mut more = docs.clone();
    for i in DOCS..DOCS + 400 {
        more.push(doc_text(i));
    }
    build(&db, &more, DOCS);
    check(&db, &more, more.len());
    db.checkpoint().unwrap();
    db.close().unwrap();

    let db = Database::open(&root).unwrap();
    check(&db, &more, more.len());
    let index_bytes = dir_size(&root.join("indexes"));
    let text_bytes: usize = more.iter().map(|w| w.join(" ").len()).sum();
    eprintln!("after more writes: text {text_bytes} bytes, index {index_bytes} bytes");
    assert!(
        index_bytes as usize <= 2 * text_bytes,
        "after more writes: text {text_bytes} bytes, index {index_bytes} bytes"
    );
}

/// 改过的文档只按新文本匹配; 删掉的文档不再被匹配 —— 短语查询也一样
#[test]
fn updated_and_deleted_docs_follow_their_current_text() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("fts.mote");
    let mut docs: Vec<String> = (0..600)
        .map(|i| format!("doc {i} {}", doc_text(i).join(" ")))
        .collect();
    let db = Database::create(&root).unwrap();
    db.execute("CREATE TABLE d (id INT PRIMARY KEY, content TEXT)")
        .unwrap()
        .materialize()
        .unwrap();
    for (i, text) in docs.iter().enumerate() {
        db.execute(&format!("INSERT INTO d VALUES ({i}, '{text}')"))
            .unwrap()
            .materialize()
            .unwrap();
    }
    db.execute("CREATE TEXT INDEX ft ON d(content)")
        .unwrap()
        .materialize()
        .unwrap();
    let tokenized: Vec<Vec<String>> = docs
        .iter()
        .map(|t| t.split(' ').map(str::to_string).collect())
        .collect();
    check(&db, &tokenized, tokenized.len());

    // 改 200 篇: 换成完全不同的词
    for i in (0..600).step_by(3) {
        let fresh = doc_text(10_000 + i).join(" ");
        db.execute(&format!("UPDATE d SET content = '{fresh}' WHERE id = {i}"))
            .unwrap()
            .materialize()
            .unwrap();
        docs[i] = fresh;
    }
    // 删 150 篇
    for i in (1..600).step_by(4) {
        db.execute(&format!("DELETE FROM d WHERE id = {i}"))
            .unwrap()
            .materialize()
            .unwrap();
    }
    let mut live: Vec<Vec<String>> = Vec::new();
    for (i, text) in docs.iter().enumerate() {
        if (1..600).step_by(4).any(|d| d == i) {
            continue;
        }
        let _ = i;
        live.push(text.split(' ').map(str::to_string).collect());
    }
    // 参照里的文档号: 按表里现在的 id 序（删掉的不在内）
    let live_ids: Vec<usize> = (0..600)
        .filter(|i| !(1..600).step_by(4).any(|d| d == *i))
        .collect();
    let phrase = |db: &Database, a: &str, b: &str| -> BTreeSet<i64> {
        ids(
            db,
            &format!("SELECT id FROM d WHERE MATCH(content, '\"{a} {b}\"')"),
        )
    };
    let want_phrase = |a: &str, b: &str| -> BTreeSet<i64> {
        live_ids
            .iter()
            .zip(live.iter())
            .filter(|(_, words)| words.windows(2).any(|w| w[0] == a && w[1] == b))
            .map(|(i, _)| *i as i64)
            .collect()
    };
    let a = doc_text(10_000)[5].clone();
    let b = doc_text(10_000)[6].clone();
    let c = doc_text(2)[20].clone();
    let e = doc_text(2)[21].clone();
    for (p, q) in [(&a, &b), (&c, &e)] {
        assert_eq!(
            phrase(&db, p, q),
            want_phrase(p, q),
            "before reopen: '{p} {q}'"
        );
    }
    db.checkpoint().unwrap();
    db.close().unwrap();

    let db = Database::open(&root).unwrap();
    for (p, q) in [(&a, &b), (&c, &e)] {
        assert_eq!(
            phrase(&db, p, q),
            want_phrase(p, q),
            "after reopen: '{p} {q}'"
        );
    }
}
