//! 向量索引建完、批量写入之后，每一行都能从入口点走到。
//!
//! 0.18.6: `CREATE VECTOR INDEX` 和多行 INSERT 走的并行建图会留下从 medoid 走不到
//! 的节点。入库的时候每个节点都保证了自己有一条入边，但"这条边可以去掉"的判定
//! （入边 > 1）和入边记账之间不是原子的：两个线程各自看到某节点有两条入边、各自
//! 去掉一条，它就一条不剩。默认参数下 0.5%–6% 的构建会出（跟线程数、数据形状有关），
//! 最差的一次 300 个节点里 70 个走不到；`WITH (max_degree = 8)` 时边表一入库就满，
//! 两个线程以上几乎每次都出。走不到的行在索引路由的查询里永远不出现 —— 拿它自己
//! 的向量搜 `ORDER BY emb <-> … LIMIT 1`，返回的是别的行。单线程建图没有这个窗口。
//!
//! 单行的写入是同一类问题的另一半（0.18.6 同样在）：给新节点挂反向边时邻居的边表
//! 满了要挤掉条目，更新则一次换掉整张出边表; 按"入边数 > 1 就可以挤掉"挑的受害者并不
//! 安全 —— 它另一条入边可能来自一个正是经由这条边才可达的节点。
//!
//! 删除行也是（0.18.6 同样在）：删掉 X 只清理了 X 在各邻居出边表里
//! 的引用，`X → y` 是 y 最后一条入边时 y 就掉了队；X 是入口点时新入口取"剩余行里 id
//! 最小的那个"，按 id 顺序删 2500 行的一半，剩下 1250 行里 1249 行走不到。另外入口点
//! 从来没写进索引目录：落盘时保证的是"从这个入口出发每个节点都走得到"，重开却换成
//! 第一行 —— 边是有向的，换了起点这份保证就不作数了。
//!
//! "可达"用 `KNN_SEARCH(emb, q, 很大的 k)` 数：它沿图走，返回的就是入口点走得到的
//! 行。前几个测试的数据是一条线上的点 `[i, 2i, 3i, 1]` 加一小簇很远的大 id，剪枝之后
//! 每个节点只剩前驱一条边，入边结构最脆 —— 与 tests/test_stability_round5.rs 同一批
//! 数据; 删除的测试用散开的随机向量（入边多的图, 每删几行出一个掉队的）。

use motedb::types::Value;
use motedb::{Database, QueryResult};
use std::collections::BTreeSet;
use tempfile::TempDir;

fn rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    match db.execute(sql).unwrap().materialize().unwrap() {
        QueryResult::Select { rows, .. } => rows,
        other => panic!("unexpected: {other:?}"),
    }
}

fn as_id(v: &Value) -> i64 {
    match v {
        Value::Integer(i) => *i,
        other => panic!("not an id: {other:?}"),
    }
}

fn sorted_ids(db: &Database, sql: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = rows(db, sql).iter().map(|r| as_id(&r[0])).collect();
    ids.sort_unstable();
    ids
}

fn line(i: i64) -> String {
    format!("[{}, {}, {}, 1]", i, i * 2, i * 3)
}

fn create_table(db: &Database) {
    db.execute("CREATE TABLE s (id INT PRIMARY KEY, emb VECTOR(4), tag TEXT)")
        .unwrap();
}

/// 写入几段连续的 id（多行 INSERT，每条 40 行）
fn insert_rows(db: &Database, ranges: &[std::ops::RangeInclusive<i64>]) {
    for range in ranges {
        let all: Vec<String> = range
            .clone()
            .map(|i| format!("({i}, '{}', 't{}')", line(i), i % 7))
            .collect();
        for chunk in all.chunks(40) {
            db.execute(&format!("INSERT INTO s VALUES {}", chunk.join(", ")))
                .unwrap();
        }
    }
}

fn expected(ranges: &[std::ops::RangeInclusive<i64>]) -> Vec<i64> {
    ranges.iter().cloned().flatten().collect()
}

/// 入口点走得到的全部行。查询点离数据很远（`dim` 维的表）, 搜索会把走得到的行都走一遍
fn reachable(db: &Database, dim: usize) -> Vec<i64> {
    let far: Vec<&str> = (0..dim)
        .map(|d| match d {
            0 => "9000000",
            1 => "18000000",
            2 => "27000000",
            _ => "1",
        })
        .collect();
    sorted_ids(
        db,
        &format!(
            "SELECT id FROM s WHERE KNN_SEARCH(emb, [{}], 1000000)",
            far.join(", ")
        ),
    )
}

fn create_index(db: &Database, with: &str) {
    db.execute(&format!("CREATE VECTOR INDEX vi ON s (emb) {with}"))
        .unwrap();
}

fn check_reachable(db: &Database, ranges: &[std::ops::RangeInclusive<i64>], what: &str) {
    let got = reachable(db, 4);
    let want = expected(ranges);
    let missing: Vec<i64> = want
        .iter()
        .copied()
        .filter(|id| !got.contains(id))
        .collect();
    assert!(
        missing.is_empty(),
        "{what}: {} of {} rows unreachable through the index: {missing:?}",
        missing.len(),
        want.len()
    );
}

/// 第 `i` 行的向量字面量: `dim` 个分量散在 [0, 1) 里, 同一个 id 永远是同一个向量
fn noise(i: i64, dim: usize) -> String {
    let mut x = (i as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(0x517C_C1B7_2722_0E95);
    let v: Vec<String> = (0..dim)
        .map(|_| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            format!("{:.5}", ((x >> 33) as f32) / (u32::MAX as f32))
        })
        .collect();
    format!("[{}]", v.join(", "))
}

fn insert_noise(db: &Database, ids: &[i64], dim: usize) {
    for chunk in ids.chunks(100) {
        let all: Vec<String> = chunk
            .iter()
            .map(|&i| format!("({i}, '{}', 't')", noise(i, dim)))
            .collect();
        db.execute(&format!("INSERT INTO s VALUES {}", all.join(", ")))
            .unwrap();
    }
}

/// 还在表里的每一行都走得到
fn check_live_reachable(db: &Database, live: &BTreeSet<i64>, dim: usize, what: &str) {
    let got: BTreeSet<i64> = reachable(db, dim).into_iter().collect();
    let missing: Vec<i64> = live.difference(&got).copied().collect();
    assert!(
        missing.is_empty(),
        "{what}: {} of {} remaining rows unreachable through the index: {missing:?}",
        missing.len(),
        live.len()
    );
}

/// 每一行拿自己的向量搜，最近邻是自己（索引路由的 `ORDER BY emb <->`，候选做精确重排）
fn check_self_match(db: &Database, ranges: &[std::ops::RangeInclusive<i64>], what: &str) {
    for id in ranges.iter().cloned().flatten() {
        let top = sorted_ids(
            db,
            &format!("SELECT id FROM s ORDER BY emb <-> '{}' LIMIT 1", line(id)),
        );
        assert_eq!(
            top,
            vec![id],
            "{what}: nearest neighbour of row {id}'s own vector is {top:?}"
        );
    }
}

/// 建完索引每一行都走得到；反复 DROP / CREATE 也一样
#[test]
fn create_vector_index_leaves_no_row_unreachable() {
    // 让索引路由的 `ORDER BY emb <->` 在小表上也生效
    std::env::set_var("MOTE_VEC_INDEX_MIN_ROWS", "100");
    for ranges in [
        vec![1..=100],
        vec![1..=50, 9_000_000..=9_000_049],
        vec![1..=300],
    ] {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path().join("c.mote")).unwrap();
        create_table(&db);
        insert_rows(&db, &ranges);

        // `max_degree = 8` 的图太稀, 自查询的 top-1 偶尔是邻近行（ANN 固有的近似）,
        // 这里只断言可达; "自己是自己的最近邻"放在默认参数的索引上（见下一个测试）
        create_index(&db, "WITH (max_degree = 8)");
        check_reachable(&db, &ranges, "CREATE VECTOR INDEX WITH (max_degree = 8)");

        for _ in 0..6 {
            db.execute("DROP INDEX vi").unwrap();
            create_index(&db, "WITH (max_degree = 8)");
            check_reachable(&db, &ranges, "rebuilt WITH (max_degree = 8)");
        }
        for _ in 0..6 {
            db.execute("DROP INDEX vi").unwrap();
            create_index(&db, "");
            check_reachable(&db, &ranges, "rebuilt with default knobs");
        }
        db.close().unwrap();
    }
}

/// 多行 INSERT 是增量的小批量并行建图（也会挤掉老节点）：每一批之后、checkpoint
/// （写缓冲落盘）之后、干净重开之后，每一行都走得到
#[test]
fn multi_row_inserts_keep_every_row_reachable() {
    std::env::set_var("MOTE_VEC_INDEX_MIN_ROWS", "100");
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("m.mote");
    let db = Database::create(&path).unwrap();
    create_table(&db);
    insert_rows(&db, &[1..=60]);
    create_index(&db, "WITH (max_degree = 8)");
    let mut ranges = vec![1..=60];
    check_reachable(&db, &ranges, "initial index");

    for batch in 0..6 {
        let start = 61 + batch * 10;
        let next = start..=start + 9;
        insert_rows(&db, std::slice::from_ref(&next));
        ranges.push(next);
        check_reachable(&db, &ranges, &format!("after INSERT batch {batch}"));
    }
    db.checkpoint().unwrap();
    check_reachable(&db, &ranges, "after checkpoint");
    db.close().unwrap();

    let db = Database::open(&path).unwrap();
    check_reachable(&db, &ranges, "after clean reopen");
    db.close().unwrap();
}

/// 大图上的增量小批量: 每一批之后立刻就修（不留"攒够多少个节点再修"的窗口 —— 那样
/// 窗口里的行在修之前搜不到）; 干净重开是原样加载，落盘的图必须连通
#[test]
fn small_batches_into_a_larger_index_stay_reachable() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("w.mote");
    let db = Database::create(&path).unwrap();
    create_table(&db);
    insert_rows(&db, &[1..=2600]);
    create_index(&db, "WITH (max_degree = 8)");
    check_reachable(&db, &[1..=2600], "index on 2600 rows");

    insert_rows(&db, &[900_001..=900_040]);
    let ranges = vec![1..=2600, 900_001..=900_040];
    check_reachable(&db, &ranges, "right after a 40-row batch");
    db.close().unwrap();

    let db = Database::open(&path).unwrap();
    check_reachable(&db, &ranges, "after batches + clean reopen");
    db.close().unwrap();
}

/// 默认参数下也会出，只是概率低：多建几次；多行 INSERT 的增量批次也一样。顺带把
/// 0.18.6 的稳定性测试断言的那件事（最近一批的 extra 行是自己的最近邻）固定下来
#[test]
fn default_knobs_every_row_is_its_own_nearest_neighbour() {
    std::env::set_var("MOTE_VEC_INDEX_MIN_ROWS", "100");
    for ranges in [
        vec![1..=85, 9_000_000..=9_000_023],
        vec![1..=50, 9_000_000..=9_000_049],
    ] {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path().join("d.mote")).unwrap();
        create_table(&db);
        insert_rows(&db, &ranges);
        create_index(&db, "");
        let mut ranges = ranges;
        for _ in 0..12 {
            check_reachable(&db, &ranges, "default knobs");
            check_self_match(&db, &ranges, "default knobs");
            db.execute("DROP INDEX vi").unwrap();
            create_index(&db, "");
        }
        // 增量的小批量, 每批之后每一行仍然是自己的最近邻
        let next = 9_010_000..=9_010_009;
        insert_rows(&db, std::slice::from_ref(&next));
        ranges.push(next);
        check_reachable(&db, &ranges, "default knobs, after an INSERT batch");
        check_self_match(&db, &ranges, "default knobs, after an INSERT batch");
        db.close().unwrap();
    }
}

/// 按 id 顺序一行一行删到只剩 5 行（途中一定删到入口点），每一段之后剩下的行都走
/// 得到; 干净重开之后也一样
#[test]
fn deleting_rows_in_id_order_keeps_the_rest_reachable() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("x.mote");
    let db = Database::create(&path).unwrap();
    create_table(&db);
    let all: Vec<i64> = (1..=2500).collect();
    insert_noise(&db, &all, 4);
    create_index(&db, "");
    let mut live: BTreeSet<i64> = all.iter().copied().collect();
    check_live_reachable(&db, &live, 4, "before deleting");

    for (n, &id) in all.iter().enumerate() {
        if live.len() <= 5 {
            break;
        }
        db.execute(&format!("DELETE FROM s WHERE id = {id}"))
            .unwrap();
        live.remove(&id);
        if [25, 250, 1250].contains(&(n + 1)) || live.len() <= 5 || live.len().is_multiple_of(250) {
            check_live_reachable(&db, &live, 4, &format!("after deleting {} rows", n + 1));
        }
    }
    db.close().unwrap();

    let db = Database::open(&path).unwrap();
    check_live_reachable(&db, &live, 4, "after clean reopen");
    db.close().unwrap();
}

/// 换一个删除顺序（伪随机）再删一半
#[test]
fn deleting_rows_in_random_order_keeps_the_rest_reachable() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join("y.mote")).unwrap();
    create_table(&db);
    let mut order: Vec<i64> = (1..=2500).collect();
    insert_noise(&db, &order, 4);
    create_index(&db, "");
    let mut live: BTreeSet<i64> = order.iter().copied().collect();
    check_live_reachable(&db, &live, 4, "before deleting");

    // 确定性的洗牌
    let mut x = 0x243F_6A88_85A3_08D3u64;
    for i in (1..order.len()).rev() {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        order.swap(i, ((x >> 33) as usize) % (i + 1));
    }
    for (n, &id) in order.iter().take(1250).enumerate() {
        db.execute(&format!("DELETE FROM s WHERE id = {id}"))
            .unwrap();
        live.remove(&id);
        if [25, 125, 250, 625, 1250].contains(&(n + 1)) {
            check_live_reachable(&db, &live, 4, &format!("after deleting {} rows", n + 1));
        }
    }
    db.close().unwrap();
}

fn create_table_dim(db: &Database, dim: usize) {
    db.execute(&format!(
        "CREATE TABLE s (id INT PRIMARY KEY, emb VECTOR({dim}), tag TEXT)"
    ))
    .unwrap();
}

/// 单行 INSERT 给新节点挂反向边，邻居的边表满了就挤掉条目: 每挤掉一个都要有"还从
/// 入口走得到"的凭据
#[test]
fn single_row_inserts_keep_every_row_reachable() {
    // 16 维、`max_degree = 16`: 邻居的边表满得快, 挤掉条目是常态（默认的 64 在这个
    // 规模上 300 次单行插入都不出, 2 万行规模上才出）
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join("r.mote")).unwrap();
    create_table_dim(&db, 16);
    let all: Vec<i64> = (1..=2400).collect();
    insert_noise(&db, &all, 16);
    create_index(&db, "WITH (max_degree = 16)");
    let mut live: BTreeSet<i64> = all.iter().copied().collect();
    check_live_reachable(&db, &live, 16, "before inserting");

    for k in 0..150 {
        let id = 10_000 + k;
        db.execute(&format!(
            "INSERT INTO s VALUES ({id}, '{}', 'x')",
            noise(id, 16)
        ))
        .unwrap();
        live.insert(id);
        if k % 10 == 9 {
            check_live_reachable(
                &db,
                &live,
                16,
                &format!("after {} single-row INSERTs", k + 1),
            );
        }
    }
    db.close().unwrap();
}

/// 更新向量是一次换掉整张出边表: 旧出边的目标不能跟着掉队
#[test]
fn updating_vectors_keeps_every_row_reachable() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join("u.mote")).unwrap();
    create_table_dim(&db, 16);
    let all: Vec<i64> = (1..=2400).collect();
    insert_noise(&db, &all, 16);
    create_index(&db, "WITH (max_degree = 16)");
    let live: BTreeSet<i64> = all.iter().copied().collect();
    check_live_reachable(&db, &live, 16, "before updating");

    for k in 0..150i64 {
        let id = 3 * k + 1;
        db.execute(&format!(
            "UPDATE s SET emb = '{}' WHERE id = {id}",
            noise(20_000 + k, 16)
        ))
        .unwrap();
        if k % 10 == 9 {
            check_live_reachable(
                &db,
                &live,
                16,
                &format!("after {} single-row UPDATEs", k + 1),
            );
        }
    }
    db.close().unwrap();
}
