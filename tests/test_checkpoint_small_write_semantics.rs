//! checkpoint 之后的小写入不再重写整张表
//!
//! 0.18.6: checkpoint 对每张有两个以上段的表做一次全量合并 —— 把所有段并成一段、
//! 顺带清掉墓碑。合并本身是对的，代价是每写一点东西、做一次 checkpoint 就把**整张表**
//! 重写一遍: 10 万行的表上插入 2 行再 checkpoint 要 250 ms（全花在合并上），100 万行
//! 约 11 s; 第二次 checkpoint（只剩一段）0.05 ms。自动 checkpoint、`close()` 走的也是
//! 这一条。
//!
//! 现在: 最老的一段当"底"，其余是"尾巴"。尾巴比底小得多（不到底的一半）时只合并尾巴
//! 自己 —— 写了多少就合并多少; 墓碑留着（它们还得遮住底里的旧版本）。尾巴只有一段就
//! 什么都不做。尾巴长到不比底小、或者各段差不多大（批量导入那种）时照旧全部合并。
//!
//! 用段的 (id, 行数) 看一张表有没有被重写: 被重写的段换了 id。

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::Value;
use motedb::MoteDB;
use std::sync::Arc;
use tempfile::TempDir;

const BASE: i64 = 20_000;

fn open(dir: &TempDir) -> Arc<MoteDB> {
    let db = Arc::new(MoteDB::create(dir.path().join("c.mote")).unwrap());
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    db
}

fn exec(db: &Arc<MoteDB>, sql: &str) {
    let stmt = Parser::new(Lexer::new(sql).tokenize().unwrap())
        .parse()
        .unwrap();
    QueryExecutor::new(db.clone())
        .execute_streaming_ref(&stmt)
        .unwrap()
        .materialize()
        .unwrap();
}

fn scalar(db: &Arc<MoteDB>, sql: &str) -> i64 {
    match QueryExecutor::new(db.clone())
        .execute_streaming_ref(
            &Parser::new(Lexer::new(sql).tokenize().unwrap())
                .parse()
                .unwrap(),
        )
        .unwrap()
        .materialize()
        .unwrap()
    {
        motedb::QueryResult::Select { rows, .. } => match &rows[0][0] {
            Value::Integer(i) => *i,
            other => panic!("not an integer: {other:?}"),
        },
        other => panic!("unexpected: {other:?}"),
    }
}

/// (段 id, 行数), 由老到新
fn segments(db: &Arc<MoteDB>) -> Vec<(u64, usize)> {
    let store = db.get_col_segment_store("t").unwrap();
    store
        .segments_snapshot()
        .iter()
        .map(|s| (s.id, s.row_count))
        .collect()
}

fn insert(db: &Arc<MoteDB>, first: i64, n: i64) {
    for chunk in (first..first + n).collect::<Vec<_>>().chunks(500) {
        let values: Vec<String> = chunk.iter().map(|i| format!("({i}, {})", i % 97)).collect();
        exec(db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
    }
}

fn checkpoint(db: &Arc<MoteDB>) {
    MoteDB::checkpoint(db).unwrap();
}

fn contents(db: &Arc<MoteDB>) -> Vec<(i64, i64)> {
    match QueryExecutor::new(db.clone())
        .execute_streaming_ref(
            &Parser::new(
                Lexer::new("SELECT id, v FROM t ORDER BY id")
                    .tokenize()
                    .unwrap(),
            )
            .parse()
            .unwrap(),
        )
        .unwrap()
        .materialize()
        .unwrap()
    {
        motedb::QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| match (&r[0], &r[1]) {
                (Value::Integer(a), Value::Integer(b)) => (*a, *b),
                other => panic!("not integers: {other:?}"),
            })
            .collect(),
        other => panic!("unexpected: {other:?}"),
    }
}

#[test]
fn a_checkpoint_after_a_small_write_leaves_the_base_segment_alone() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    insert(&db, 0, BASE);
    checkpoint(&db);
    let base = segments(&db);
    assert_eq!(
        base.len(),
        1,
        "the bulk load is one segment after a checkpoint"
    );
    assert_eq!(base[0].1, BASE as usize);

    // 插入 2 行, checkpoint: 底原样不动
    insert(&db, BASE, 2);
    checkpoint(&db);
    let after = segments(&db);
    assert_eq!(
        after[0], base[0],
        "the base segment was rewritten for a 2-row write"
    );
    assert!(after.len() <= 2, "segments: {after:?}");
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), BASE + 2);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE id >= 20000"), 2);

    // 再来 8 轮小写入: 尾巴合并自己, 段数不超过 2, 底一直不动
    for round in 1..=8 {
        insert(&db, BASE + 2 + (round - 1) * 3, 3);
        checkpoint(&db);
        let now = segments(&db);
        assert_eq!(
            now[0], base[0],
            "round {round}: the base segment was rewritten"
        );
        assert!(now.len() <= 2, "round {round}: segments: {now:?}");
    }

    // 底里的行删掉、改掉: 墓碑和新版本在尾巴里, 照样生效
    exec(&db, "DELETE FROM t WHERE id = 5");
    exec(&db, "UPDATE t SET v = -1 WHERE id = 6");
    checkpoint(&db);
    let now = segments(&db);
    assert_eq!(
        now[0], base[0],
        "deleting a base row rewrote the base segment"
    );
    let rows = BASE + 2 + 24 - 1;
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), rows);
    assert_eq!(scalar(&db, "SELECT v FROM t WHERE id = 6"), -1);
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t WHERE id = 5"), 0);
    let expected: Vec<(i64, i64)> = (0..BASE + 2 + 24)
        .filter(|id| *id != 5)
        .map(|id| (id, if id == 6 { -1 } else { id % 97 }))
        .collect();
    assert_eq!(contents(&db), expected);

    // 重开之后一样
    let path = dir.path().join("c.mote");
    drop(db);
    let db = Arc::new(MoteDB::open(&path).unwrap());
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), rows);
    assert_eq!(contents(&db), expected);
}

#[test]
fn the_tail_is_merged_into_the_base_once_it_grows() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    insert(&db, 0, BASE);
    checkpoint(&db);
    let base = segments(&db);

    // 每轮 1,500 行、每轮一次 checkpoint, 共 10 轮。尾巴不到底的一半时只合并尾巴（底
    // 不动）; 第 7 轮尾巴过半, 整体合并成一段 —— 10 次 checkpoint 里整张表只重写了 1 次
    // （0.18.6: 每次）。之后 `VACUUM` 是显式回收点: 全量合并
    let mut rewrites = 0;
    let mut current = base[0];
    for round in 1..=10 {
        insert(&db, BASE + (round - 1) * 1_500, 1_500);
        checkpoint(&db);
        let now = segments(&db);
        assert!(now.len() <= 2, "round {round}: segments: {now:?}");
        if now[0] != current {
            rewrites += 1;
            current = now[0];
        }
        assert_eq!(
            scalar(&db, "SELECT COUNT(*) FROM t"),
            BASE + round * 1_500,
            "round {round}"
        );
    }
    assert_eq!(
        rewrites, 1,
        "the base was rewritten {rewrites} times in 10 checkpoints"
    );
    // 之后的尾巴（4,500 行）又比新的底（35,000 行）小得多: 留着
    assert_eq!(segments(&db).len(), 2, "segments: {:?}", segments(&db));
}

#[test]
fn vacuum_merges_everything_and_reclaims_space() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    insert(&db, 0, BASE);
    checkpoint(&db);
    insert(&db, BASE, 50);
    exec(&db, "DELETE FROM t WHERE id < 100");
    checkpoint(&db);
    let live = BASE + 50 - 100;
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), live);

    // 显式回收: 底里的 100 行死数据清掉, 表回到一段
    MoteDB::vacuum(&db).unwrap();
    let now = segments(&db);
    assert_eq!(now.len(), 1, "segments: {now:?}");
    assert_eq!(
        now[0].1, live as usize,
        "dead rows are gone from the segment"
    );
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), live);
}

#[test]
fn segments_of_similar_size_still_collapse_into_one() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    // 批量导入那种: 几段差不多大、没有可以留守的"底" —— 一次 checkpoint 全部并成一段
    for round in 0..4 {
        insert(&db, round * 300, 300);
        MoteDB::flush(&db).unwrap();
    }
    assert_eq!(segments(&db).len(), 4, "segments: {:?}", segments(&db));
    // 再写一行: 没有未落盘的写入时 checkpoint 直接返回, 不合并
    insert(&db, 1_200, 10);
    checkpoint(&db);
    assert_eq!(segments(&db).len(), 1, "segments: {:?}", segments(&db));
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), 1_210);
}
