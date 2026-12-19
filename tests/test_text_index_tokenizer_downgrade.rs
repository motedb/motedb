//! 一个 0.18.7 的进程写过全文索引之后回到 0.18.8。
//!
//! 0.18.7 不认得分词器: 它按默认分词器加载每一个索引, 落盘时给每一个索引盖的都是默认
//! 分词器的印记; 打开一个 0.18.8 写的库时, 它因为不认得索引上的印记而把索引整个重建
//! 一遍（两个目录删掉新建）, 分词器的记录在目录旁边, 它没碰。
//!
//! 0.18.8 打开时两样都认得出来 —— 印记不是这个索引的分词器的, 就按它自己的分词器从表
//! 重建。这两条说的是 0.18.8 才有的行为, 在 0.18.7 上无从复现; 把 0.18.8 里的印记比较
//! 换回旧写法, 第一条的 `MATCH('新之')` 就是 `[]`。
//! 真的用 v0.18.7 源码读写一遍再回来的实跑, 见本轮报告。

use motedb::types::Value;
use motedb::Database;
use std::path::Path;
use tempfile::TempDir;

/// 默认分词器, 包一层让它"说不出自己的名字" —— 0.18.7 加载索引时就是这样一个对象。
struct Words(motedb::tokenizers::AutoTokenizer);

impl motedb::index::text_types::Tokenizer for Words {
    fn tokenize(&self, text: &str) -> Vec<motedb::index::text_types::Token> {
        self.0.tokenize(text)
    }
    fn name(&self) -> &str {
        "words"
    }
}

/// 把索引元数据里的印记换成 0.18.7 落盘时写的那一个（它给每一个索引写的都是这一个）。
fn stamp_as_0_18_7_wrote_it(meta: &Path) {
    let mut bytes = std::fs::read(meta).unwrap();
    let ours = b"ngram(2)/v1";
    let at = bytes
        .windows(ours.len())
        .position(|w| w == ours)
        .expect("this build's stamp in the index metadata");
    bytes[at - 8..at].copy_from_slice(&7u64.to_le_bytes());
    bytes[at..at + ours.len()].copy_from_slice(b"auto_v1\0\0\0\0");
    std::fs::write(meta, &bytes).unwrap();
}

const CREATE_TABLE: &str = "CREATE TABLE zh (id INT PRIMARY KEY, content TEXT)";
const SEED: &str = "INSERT INTO zh VALUES (1, '机器人控制系统'), (2, '传感器数据采集'), \
                    (3, '自动驾驶感知')";
const NGRAM: &str = "CREATE TEXT INDEX zh_content ON zh(content) USING TOKENIZER ngram(2)";

fn match_ids(db: &Database, term: &str) -> Vec<i64> {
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
}

/// 二元切分下这些查询的答案 —— 按子串, 不按词。
fn assert_ngram_answers(db: &Database) {
    assert_eq!(match_ids(db, "机器人"), vec![1]);
    assert_eq!(match_ids(db, "器人"), vec![1]);
    assert_eq!(match_ids(db, "数据"), vec![2]);
    assert_eq!(match_ids(db, "驾驶"), vec![3]);
}

/// 一个 0.18.7 的进程写过这个索引之后: 它按默认分词器加载了它, 处理更新时旧的二元组留在
/// 倒排里、新文本按词切了进去, 落盘时盖的是默认分词器的印记。0.18.8 打开时认得出那个
/// 印记 —— 按索引自己的分词器从表重建。
#[test]
fn an_index_written_by_0_18_7_is_rebuilt_in_its_own_tokenizer() {
    use motedb::index::text_fts::TextFTSIndex;
    use std::sync::Arc;

    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    db.execute(CREATE_TABLE).unwrap();
    db.execute(SEED).unwrap();
    db.execute(NGRAM).unwrap();
    db.execute("UPDATE zh SET content = '更新之后的内容' WHERE id = 1")
        .unwrap();
    db.close().unwrap();

    // 0.18.7 留下的索引, 照它的样子重做一遍: 更新之前的倒排（二元组）, 然后同一次更新经
    // 一个按词切分的索引对象 —— 旧的二元组留在里面, 新文本按词切了进去。
    let base = root.join("indexes").join("text_zh_content");
    let mut before = TextFTSIndex::replace(
        base.clone(),
        motedb::index::text_types::TokenizerSpec::Ngram(2),
    )
    .unwrap();
    for (id, text) in [
        (1, "机器人控制系统"),
        (2, "传感器数据采集"),
        (3, "自动驾驶感知"),
    ] {
        before.insert(id, text).unwrap();
    }
    before.flush().unwrap();
    drop(before);
    let mut index =
        TextFTSIndex::with_config(base.clone(), Arc::new(Words(Default::default())), true, 32)
            .unwrap();
    index.update(1, "机器人控制系统", "更新之后的内容").unwrap();
    index.flush().unwrap();
    drop(index);
    // 它落盘时写下的印记。
    stamp_as_0_18_7_wrote_it(&base.with_extension("fts.d").join("index_meta.bin"));

    let db = Database::open(root).unwrap();
    // 跨在"更新"和"之后"之间的那个二元组: 按词切的索引里没有它。
    assert_eq!(match_ids(&db, "新之"), vec![1]);
    assert_eq!(match_ids(&db, "更新"), vec![1]);
    // 第 1 行原来的文本不在了, 它的二元组也不在了。
    assert_eq!(match_ids(&db, "器人"), Vec::<i64>::new());
    assert_eq!(match_ids(&db, "数据"), vec![2]);
    assert_eq!(match_ids(&db, "驾驶"), vec![3]);
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    assert_eq!(match_ids(&db, "新之"), vec![1]);
    assert_eq!(match_ids(&db, "器人"), Vec::<i64>::new());
    db.close().unwrap();
}

/// 0.18.7 打开 0.18.8 写的库时不认得索引上的印记 —— 把两个目录删掉, 按默认分词器把索引
/// 重建了一遍。分词器的记录在目录旁边, 它没碰: 0.18.8 回来时照它重建。
#[test]
fn an_index_rebuilt_by_0_18_7_is_rebuilt_again_in_its_own_tokenizer() {
    use motedb::index::text_fts::TextFTSIndex;
    use std::sync::Arc;

    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    db.execute(CREATE_TABLE).unwrap();
    db.execute(SEED).unwrap();
    db.execute(NGRAM).unwrap();
    db.close().unwrap();

    // 0.18.7 的重建, 照它的样子: 两个目录是新建的, 里面是按词切的倒排, 印记是它的。
    let base = root.join("indexes").join("text_zh_content");
    std::fs::remove_dir_all(base.with_extension("fts.d")).unwrap();
    std::fs::remove_dir_all(base.with_extension("dict.d")).unwrap();
    let mut theirs =
        TextFTSIndex::with_config(base.clone(), Arc::new(Words(Default::default())), true, 32)
            .unwrap();
    for (id, text) in [
        (1, "机器人控制系统"),
        (2, "传感器数据采集"),
        (3, "自动驾驶感知"),
    ] {
        theirs.insert(id, text).unwrap();
    }
    theirs.flush().unwrap();
    drop(theirs);
    stamp_as_0_18_7_wrote_it(&base.with_extension("fts.d").join("index_meta.bin"));
    assert_eq!(
        std::fs::read_to_string(TextFTSIndex::tokenizer_file(&base)).unwrap(),
        "ngram(2)",
        "the record of the tokenizer is where 0.18.7 did not look"
    );

    let db = Database::open(root).unwrap();
    assert_ngram_answers(&db);
    db.close().unwrap();
}
