//! 全文索引的分词器是索引身份的一部分: 建的时候选了 `USING TOKENIZER ngram(2)` /
//! `whitespace`, 之后每一次打开、每一次重建都还是它。
//!
//! 0.18.7 及更早: 分词器只在建索引的那一次存在, 没有落到盘上。重开时索引按默认分词器
//! 加载 —— 倒排还是原来的分词器切的, 查询和之后写进来的行按默认分词器切:
//!
//!     CREATE TEXT INDEX zh_content ON zh(content) USING TOKENIZER ngram(2)
//!     MATCH(content, '机器人')      重开前 [1]     重开后 []
//!     （重开后再写一行 '机器人视觉', 同一个查询只返回新的一行）
//!
//! 打开时按表重建索引的路（WAL 里有要重放的行、索引里的文档数和表的行数对不上）重建出来
//! 的也是默认分词器的索引。
//!
//! 这里每一条都先在未修改的 0.18.7 上复现。0.18.7 写过之后回到 0.18.8 的那两条在
//! `test_text_index_tokenizer_downgrade` 里（它们要读 0.18.8 才有的文件）。

use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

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

fn match_ids(db: &Database, term: &str) -> Vec<i64> {
    ids_of(
        db,
        &format!("SELECT id FROM zh WHERE MATCH(content, '{term}')"),
    )
}

const CREATE_TABLE: &str = "CREATE TABLE zh (id INT PRIMARY KEY, content TEXT)";
const SEED: &str = "INSERT INTO zh VALUES (1, '机器人控制系统'), (2, '传感器数据采集'), \
                    (3, '自动驾驶感知')";
const NGRAM: &str = "CREATE TEXT INDEX zh_content ON zh(content) USING TOKENIZER ngram(2)";

/// 二元切分下这些查询的答案 —— 按子串, 不按词。
fn assert_ngram_answers(db: &Database, fourth: Option<&[i64]>) {
    assert_eq!(
        match_ids(db, "机器人"),
        match fourth {
            Some(f) => vec![1, f[0]],
            None => vec![1],
        }
    );
    assert_eq!(
        match_ids(db, "器人"),
        match fourth {
            Some(f) => vec![1, f[0]],
            None => vec![1],
        }
    );
    assert_eq!(match_ids(db, "数据"), vec![2]);
    assert_eq!(match_ids(db, "驾驶"), vec![3]);
    if let Some(f) = fourth {
        // 跨在"机器人"和"视觉"两个词之间的那一个二元组: 只有二元切分认得它。
        assert_eq!(match_ids(db, "人视"), vec![f[0]]);
        assert_eq!(match_ids(db, "视觉"), vec![f[0]]);
    }
}

/// 重开之后 `MATCH` 的答案和重开之前一样; 重开之后写进来的行也按索引自己的分词器切。
#[test]
fn an_ngram_index_answers_the_same_way_after_a_reopen() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    db.execute(CREATE_TABLE).unwrap();
    db.execute(SEED).unwrap();
    db.execute(NGRAM).unwrap();
    assert_ngram_answers(&db, None);
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    assert_ngram_answers(&db, None);
    db.execute("INSERT INTO zh VALUES (4, '机器人视觉')")
        .unwrap();
    assert_ngram_answers(&db, Some(&[4]));
    db.close().unwrap();

    // 再开一次: 新的那一行落盘时也是按二元切的。
    let db = Database::open(root).unwrap();
    assert_ngram_answers(&db, Some(&[4]));
    db.close().unwrap();
}

/// `whitespace`: 整串是一个词。重开之后 `MATCH` 只认整串 —— 哪怕默认分词器会把它切成
/// 好几个词。
#[test]
fn a_whitespace_index_answers_the_same_way_after_a_reopen() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let db = Database::create(root).unwrap();
    db.execute(CREATE_TABLE).unwrap();
    db.execute(SEED).unwrap();
    db.execute("CREATE TEXT INDEX zh_content ON zh(content) USING TOKENIZER whitespace")
        .unwrap();
    let whole = |db: &Database| {
        assert_eq!(match_ids(db, "机器人控制系统"), vec![1]);
        assert_eq!(match_ids(db, "机器人"), Vec::<i64>::new());
        assert_eq!(match_ids(db, "数据"), Vec::<i64>::new());
    };
    whole(&db);
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    whole(&db);
    db.execute("INSERT INTO zh VALUES (4, '深度学习模型训练')")
        .unwrap();
    whole(&db);
    assert_eq!(match_ids(&db, "深度学习模型训练"), vec![4]);
    assert_eq!(match_ids(&db, "训练"), Vec::<i64>::new());
    db.close().unwrap();
}

/// 打开时按表重建（WAL 里有要重放的行）: 重建出来的索引还是二元切分的。
#[test]
fn an_index_rebuilt_for_replayed_rows_keeps_its_tokenizer() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    run_child(root, "wal");

    let db = Database::open(root).unwrap();
    assert_eq!(
        ids_of(&db, "SELECT id FROM zh"),
        vec![1, 2, 3, 4],
        "the rows in the WAL were replayed"
    );
    assert_ngram_answers(&db, Some(&[4]));
    db.close().unwrap();

    let db = Database::open(root).unwrap();
    assert_ngram_answers(&db, Some(&[4]));
    db.close().unwrap();
}

/// 打开时按表重建（上一次没有正常关闭, 索引文件里的文档数和表的行数对不上）: 同上。
#[test]
fn an_index_rebuilt_after_an_unclean_close_keeps_its_tokenizer() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    run_child(root, "unclean");

    let db = Database::open(root).unwrap();
    assert_eq!(ids_of(&db, "SELECT id FROM zh"), vec![1, 2, 3]);
    assert_ngram_answers(&db, None);
    db.execute("INSERT INTO zh VALUES (4, '机器人视觉')")
        .unwrap();
    assert_ngram_answers(&db, Some(&[4]));
    db.close().unwrap();
}

/// Rust 的 `MoteDB::create_text_index_with_tokenizer` 走的是同一条路（行号就是整数主键）。
#[test]
fn the_rust_api_keeps_the_tokenizer_too() {
    use motedb::types::{ColumnDef, ColumnType, TableSchema};
    use motedb::MoteDB;
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("api.mote");
    let mut id = [0u64; 3];
    let answers = |db: &MoteDB, id: &[u64; 3]| {
        let search = |term: &str| {
            let mut ids = db.text_search("zh_content", term).unwrap();
            ids.sort_unstable();
            ids
        };
        assert_eq!(search("机器人"), vec![id[0]]);
        assert_eq!(search("器人"), vec![id[0]]);
        assert_eq!(search("数据"), vec![id[1]]);
    };
    {
        let db = MoteDB::create(&path).unwrap();
        db.create_table(TableSchema::new(
            "zh".into(),
            vec![
                ColumnDef::new("id".into(), ColumnType::Integer, 0),
                ColumnDef::new("content".into(), ColumnType::Text, 1),
            ],
        ))
        .unwrap();
        for (i, (key, text)) in [
            (1, "机器人控制系统"),
            (2, "传感器数据采集"),
            (3, "自动驾驶感知"),
        ]
        .into_iter()
        .enumerate()
        {
            id[i] = db
                .insert_row_to_table("zh", vec![Value::Integer(key), Value::Text(text.into())])
                .unwrap();
        }
        db.create_text_index_with_tokenizer("zh_content", Some(("ngram".into(), Some(2))))
            .unwrap();
        answers(&db, &id);
    }

    let db = MoteDB::open(&path).unwrap();
    answers(&db, &id);
}

/// 子进程入口（`MOTEDB_TOKENIZER_CHILD_DIR`）: 建表、三行、checkpoint、建二元切分的
/// 索引。`wal` 再写一行（留在 WAL 里）; `unclean` 到此为止。都不关库就退出。
#[test]
fn text_index_tokenizer_child_mode() {
    let Ok(dir) = std::env::var("MOTEDB_TOKENIZER_CHILD_DIR") else {
        return; // normal suite run — not a child invocation
    };
    let root = PathBuf::from(dir);
    let mode = std::env::var("MOTEDB_TOKENIZER_CHILD_MODE").unwrap();
    let db = Database::create(&root).unwrap();
    db.execute(CREATE_TABLE).unwrap();
    db.execute(SEED).unwrap();
    db.checkpoint().unwrap();
    db.execute(NGRAM).unwrap();
    if mode == "wal" {
        db.execute("INSERT INTO zh VALUES (4, '机器人视觉')")
            .unwrap();
    } else {
        assert_eq!(mode, "unclean", "unknown child mode `{mode}`");
    }
    // No close: no clean-close stamp, the WAL keeps what was written after the checkpoint.
    std::process::exit(0);
}

fn run_child(root: &Path, mode: &str) {
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("text_index_tokenizer_child_mode")
        .arg("--exact")
        .env("MOTEDB_TOKENIZER_CHILD_DIR", root)
        .env("MOTEDB_TOKENIZER_CHILD_MODE", mode)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(child.success(), "child mode `{mode}` failed");
}
