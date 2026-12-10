//! 进程被 kill -9 之后，向量索引 / 空间索引的查询必须看得到恢复出来的全部行。
//!
//! 0.18.6 上这两类索引只在部分写入路径上落盘（`close()`、多值 INSERT 的批量路径、
//! checkpoint 刷缓冲时的批量路径），运行中最后一次落盘之后提交的写入不在磁盘上的
//! 索引里; 重开时索引原样加载，WAL 回放只把行写回列段存储，不按数据重建（列索引
//! 和全文索引会）。本用例的场景下（实测）:
//!   - 向量索引: 子进程 checkpoint 之前追加的 31 行搜不到 —— 1330 行里只有 1299 行
//!     能经索引取到，`ORDER BY emb <-> q LIMIT 1` 用这些行自己的向量查，返回的是
//!     邻居; 未入图的行不到表的 5%，新鲜度护栏不触发;
//!   - 空间索引: 1330 行里只有 1255 行能经索引取到（老行也缺），被挪到别处的点还在
//!     原来的位置上被搜到，`ST_KNN_3D` / `ORDER BY ST_DISTANCE_3D` 结果错。
//!
//! 现在打开数据库时，上一次关闭不干净（或某张表回放过 WAL 记录）就按表数据重建
//! 这两类索引; 重建失败的索引从内存里摘掉，查询走不带索引的路径。直接 Drop（没有
//! 调 close）的句柄先落盘再盖"干净关闭"的章。
//!
//! 做法: 父进程建表、建索引、逐行写入 1300 行后关闭; 子进程重开，给 a 组表逐行追加、
//! 删一行、挪一行之后 `checkpoint()`，再给 b 组表做同样三件事（这些只靠 WAL），写
//! 好就绪标记后被 SIGKILL。父进程重开，按行模型逐项核对; 再干净重开一遍。
//!
//! `MOTE_VEC_INDEX_MIN_ROWS=100` 让这个规模的表也走向量图（默认门槛 20,000 行只
//! 改变规模，不改路由逻辑）。

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

/// 点阵边长: id = x + SIDE·y + SIDE²·z。坐标一律按 ×10 存成整数，距离用整数算。
const SIDE: i64 = 11;
const TOTAL: i64 = SIDE * SIDE * SIDE;
/// 父进程写入 0..SEED，子进程追加 SEED..TOTAL
const SEED: i64 = 1300;
const DELETED: i64 = 5;
/// 这一行的向量 / 点在子进程里被挪到点阵之外
const MOVED: i64 = 7;
const MOVED_TO: [i64; 3] = [95, 5, 95];
/// a 组: 子进程的追加发生在它自己的 checkpoint 之前（行已落盘、WAL 已截断）
/// b 组: 追加发生在 checkpoint 之后（行只靠 WAL 回放）
const VECTOR_TABLES: [&str; 2] = ["va", "vb"];
const SPATIAL_TABLES: [&str; 2] = ["pa", "pb"];

fn coords(id: i64) -> [i64; 3] {
    if id == MOVED {
        return MOVED_TO;
    }
    [
        (id % SIDE) * 10,
        ((id / SIDE) % SIDE) * 10,
        (id / (SIDE * SIDE)) * 10,
    ]
}

/// 离开点阵的查询点（坐标 ×10）
const QUERIES: [[i64; 3]; 4] = [[7, 1, 4], [57, 56, 51], [108, 106, 103], [51, 53, 54]];

/// `q` 的近邻，按距离升序、平局按 id
fn by_distance(live: &[i64], q: [i64; 3]) -> Vec<(i64, i64)> {
    let mut d: Vec<(i64, i64)> = live
        .iter()
        .map(|&id| {
            let c = coords(id);
            (
                (c[0] - q[0]).pow(2) + (c[1] - q[1]).pow(2) + (c[2] - q[2]).pow(2),
                id,
            )
        })
        .collect();
    d.sort_unstable();
    d
}

/// `q` 在 `live` 里的最近 `k` 个，按 id 升序
fn nearest(live: &[i64], q: [i64; 3], k: usize) -> Vec<i64> {
    let mut ids: Vec<i64> = by_distance(live, q)[..k]
        .iter()
        .map(|&(_, id)| id)
        .collect();
    ids.sort_unstable();
    ids
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<Value>> {
    match db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"))
    {
        QueryResult::Select { rows, .. } => rows,
        other => panic!("{sql}: unexpected result {other:?}"),
    }
}

fn count(db: &Database, sql: &str) -> i64 {
    let got = rows(db, sql);
    match got.first().and_then(|r| r.first()) {
        Some(Value::Integer(i)) => *i,
        other => panic!("{sql}: {:?} is not a count", other),
    }
}

fn sorted_ids(db: &Database, sql: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = rows(db, sql)
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{sql}: {:?} is not an integer", other),
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// 第一列，按输出顺序
fn output_ids(db: &Database, sql: &str) -> Vec<i64> {
    rows(db, sql)
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{sql}: {:?} is not an integer", other),
        })
        .collect()
}

fn top1(db: &Database, sql: &str) -> i64 {
    let got = rows(db, sql);
    match got.first().and_then(|r| r.first()) {
        Some(Value::Integer(i)) if got.len() == 1 => *i,
        _ => -1,
    }
}

fn vector_literal(c: [i64; 3]) -> String {
    format!(
        "'[{}, {}, {}, 0]'",
        c[0] as f64 / 10.0,
        c[1] as f64 / 10.0,
        c[2] as f64 / 10.0
    )
}

fn point_args(c: [i64; 3]) -> String {
    format!(
        "{}, {}, {}",
        c[0] as f64 / 10.0,
        c[1] as f64 / 10.0,
        c[2] as f64 / 10.0
    )
}

fn point_literal(c: [i64; 3]) -> String {
    format!("POINT3D({})", point_args(c))
}

fn value(table: &str, id: i64) -> String {
    let c = coords(id);
    if VECTOR_TABLES.contains(&table) {
        format!("({}, {})", id, vector_literal(c))
    } else {
        format!("({}, {})", id, point_literal(c))
    }
}

/// 子进程对一张表做的事: 逐行追加、删一行、把 MOVED 挪出点阵。追加是一行一条
/// INSERT —— 多值 INSERT 走批量路径，会顺手把索引落盘，崩溃之后就不缺了。
fn child_writes(db: &Database, table: &str) {
    for id in SEED..TOTAL {
        db.execute(&format!("INSERT INTO {table} VALUES {}", value(table, id)))
            .unwrap_or_else(|e| panic!("{table}: append {id}: {e}"));
    }
    db.execute(&format!("DELETE FROM {table} WHERE id = {DELETED}"))
        .unwrap_or_else(|e| panic!("{table}: delete: {e}"));
    let (column, literal) = if VECTOR_TABLES.contains(&table) {
        ("emb", vector_literal(MOVED_TO))
    } else {
        ("loc", point_literal(MOVED_TO))
    };
    db.execute(&format!(
        "UPDATE {table} SET {column} = {literal} WHERE id = {MOVED}"
    ))
    .unwrap_or_else(|e| panic!("{table}: update: {e}"));
}

fn seed(db_path: &std::path::Path) {
    let db = Database::create(db_path).unwrap();
    for t in VECTOR_TABLES {
        db.execute(&format!(
            "CREATE TABLE {t} (id INT PRIMARY KEY, emb VECTOR(4))"
        ))
        .unwrap();
    }
    for t in SPATIAL_TABLES {
        db.execute(&format!(
            "CREATE TABLE {t} (id INT PRIMARY KEY, loc GEOMETRY)"
        ))
        .unwrap();
    }
    for t in VECTOR_TABLES.iter().chain(SPATIAL_TABLES.iter()) {
        for id in 0..SEED {
            db.execute(&format!("INSERT INTO {t} VALUES {}", value(t, id)))
                .unwrap();
        }
    }
    for t in VECTOR_TABLES {
        db.execute(&format!("CREATE VECTOR INDEX {t}_emb ON {t}(emb)"))
            .unwrap();
    }
    for t in SPATIAL_TABLES {
        db.execute(&format!("CREATE SPATIAL INDEX {t}_loc ON {t}(loc)"))
            .unwrap();
    }
    // 等建索引的后台批次跑完再关闭
    std::thread::sleep(Duration::from_secs(3));
    db.close().unwrap();
}

/// 逐项核对，返回不符合的项。`KNN_SEARCH` / `ST_KNN_3D` 先查 —— 0.18.6 上
/// `ORDER BY … <->` 的护栏会顺带触发后台重建，先查它会掩盖这两条路径的缺口。
fn check(db: &Database, live: &[i64], phase: &str) -> Vec<String> {
    let mut bad: Vec<String> = Vec::new();
    let samples: Vec<i64> = live
        .iter()
        .copied()
        .filter(|id| id % 7 == 0 || *id >= SEED)
        .collect();

    for q in QUERIES {
        assert!(
            by_distance(live, q)[..6]
                .windows(2)
                .all(|w| w[0].0 != w[1].0),
            "test data: query {q:?} has a tie among its six nearest rows"
        );
    }

    for t in VECTOR_TABLES {
        let n = count(db, &format!("SELECT COUNT(*) FROM {t}"));
        if n != live.len() as i64 {
            bad.push(format!("{phase}: COUNT(*) {t} = {n}"));
        }
        // `KNN_SEARCH` 直接读图、不重排，是近似结果（由近到远出）: 最近的那一行必须
        // 排第一，返回的行都得是模型里靠前的。
        for q in QUERIES {
            let sql = format!(
                "SELECT id FROM {t} WHERE KNN_SEARCH(emb, {}, 5)",
                vector_literal(q)
            );
            let (got, want) = (output_ids(db, &sql), nearest(live, q, 9));
            if got.first() != nearest(live, q, 1).first() || got.iter().any(|id| !want.contains(id))
            {
                bad.push(format!(
                    "{phase}: {sql} => {got:?}, nearest first and within {:?}",
                    nearest(live, q, 5)
                ));
            }
        }
        // 索引里有全部行（图的节点数是精确的; 近邻搜索本身是近似的，不拿它数行）
        let nodes = db
            .vector_index_stats(&format!("{t}_emb"))
            .unwrap_or_else(|e| panic!("vector_index_stats {t}: {e}"))
            .total_vectors;
        if nodes != live.len() {
            bad.push(format!("{phase}: vector index {t} holds {nodes} rows"));
        }
        for &id in &samples {
            let sql = format!(
                "SELECT id FROM {t} ORDER BY emb <-> {} LIMIT 1",
                vector_literal(coords(id))
            );
            let got = top1(db, &sql);
            if got != id {
                bad.push(format!("{phase}: {sql} => {got}, want {id}"));
            }
        }
    }

    for t in SPATIAL_TABLES {
        for q in QUERIES {
            let sql = format!(
                "SELECT id FROM {t} WHERE ST_KNN_3D(loc, {}, 5) ORDER BY id",
                point_args(q)
            );
            let (got, want) = (sorted_ids(db, &sql), nearest(live, q, 5));
            if got != want {
                bad.push(format!("{phase}: {sql} => {got:?}, want {want:?}"));
            }
        }
        let n = count(
            db,
            &format!("SELECT COUNT(*) FROM {t} WHERE ST_KNN_3D(loc, 0, 0, 0, 5000)"),
        );
        if n != live.len() as i64 {
            bad.push(format!(
                "{phase}: rows reachable through the spatial index {t} = {n}"
            ));
        }
        for &id in &samples {
            let sql = format!(
                "SELECT id FROM {t} WHERE ST_KNN_3D(loc, {}, 1)",
                point_args(coords(id))
            );
            let got = top1(db, &sql);
            if got != id {
                bad.push(format!("{phase}: {sql} => {got}, want {id}"));
            }
            let sql = format!(
                "SELECT id FROM {t} ORDER BY ST_DISTANCE_3D(loc, {}) LIMIT 1",
                point_args(coords(id))
            );
            let got = top1(db, &sql);
            if got != id {
                bad.push(format!("{phase}: {sql} => {got}, want {id}"));
            }
        }
    }
    bad
}

/// 每个向量索引里的节点数（建完 / 重开之后是准确的）
fn graph_sizes(db: &Database) -> Vec<(String, usize)> {
    VECTOR_TABLES
        .iter()
        .map(|t| {
            let stats = db
                .vector_index_stats(&format!("{t}_emb"))
                .unwrap_or_else(|e| panic!("vector_index_stats {t}: {e}"));
            (t.to_string(), stats.total_vectors)
        })
        .collect()
}

#[test]
fn recovered_rows_are_visible_to_vector_and_spatial_indexes() {
    std::env::set_var("MOTE_VEC_INDEX_MIN_ROWS", "100");
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("crash.mote");
    let ready = dir.path().join("ready");
    seed(&db_path);

    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("crash_recovery_child_mode")
        .arg("--exact")
        .env("MOTEDB_CRASH_CHILD_DB", &db_path)
        .env("MOTEDB_CRASH_CHILD_READY", &ready)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while !ready.exists() {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("child exited before it was ready: {status}");
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "child did not become ready"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    child.kill().expect("kill child");
    child.wait().unwrap();

    let live: Vec<i64> = (0..TOTAL).filter(|id| *id != DELETED).collect();
    let db = Database::open(&db_path).expect("reopen after kill -9");
    eprintln!(
        "[crash-index] graph sizes right after reopen: {:?}",
        graph_sizes(&db)
    );
    let bad = check(&db, &live, "after kill -9");
    assert!(
        bad.is_empty(),
        "{} failures:\n{}",
        bad.len(),
        bad.join("\n")
    );

    // 干净重开: 不再有恢复工作，结果不变
    db.close().unwrap();
    let db = Database::open(&db_path).unwrap();
    let bad = check(&db, &live, "clean reopen");
    assert!(
        bad.is_empty(),
        "{} failures:\n{}",
        bad.len(),
        bad.join("\n")
    );
    db.close().unwrap();
}

#[test]
fn crash_recovery_child_mode() {
    let Ok(db_path) = std::env::var("MOTEDB_CRASH_CHILD_DB") else {
        return; // normal suite run — not a child invocation
    };
    let ready = PathBuf::from(std::env::var("MOTEDB_CRASH_CHILD_READY").unwrap());
    let db = Database::open(&db_path).expect("child: open");
    for t in ["va", "pa"] {
        child_writes(&db, t);
    }
    db.checkpoint().expect("child: checkpoint");
    for t in ["vb", "pb"] {
        child_writes(&db, t);
    }
    std::fs::write(&ready, b"ready").unwrap();
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}
