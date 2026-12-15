//! 配置项说了就要算数。
//!
//! 0.18.6 及更早: `wal_config.max_wal_size` 接受、不读 —— WAL 到多大触发 checkpoint 只看
//! `auto_checkpoint.max_wal_size_bytes`（默认 16 MB）, 把它调成 256 KB 没有任何效果。

use motedb::config::{AutoCheckpointConfig, DBConfig, WALConfig};
use motedb::Database;
use std::path::Path;
use std::time::{Duration, Instant};

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap().materialize().unwrap();
}

fn count(db: &Database, sql: &str) -> i64 {
    match db.execute(sql).unwrap().materialize().unwrap() {
        motedb::QueryResult::Select { rows, .. } => match rows[0][0] {
            motedb::types::Value::Integer(n) => n,
            ref other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

fn dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    for e in std::fs::read_dir(path).unwrap().flatten() {
        total += e.metadata().map(|m| m.len()).unwrap_or(0);
    }
    total
}

/// 把 `wal_config.max_wal_size` 调到 256 KB: WAL 一过线, 后台线程看见就 checkpoint,
/// WAL 目录随之变小。默认的触发线是 16 MB, 这点写入碰不到它。
///
/// 逐行 INSERT 才写 WAL（多行 INSERT 走段直写, 不经 WAL）, 每行在 WAL 里约 480 字节。
#[test]
fn wal_max_size_lowers_the_checkpoint_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("db.mote");
    let limit = 256 * 1024u64;
    let config = DBConfig {
        auto_checkpoint: Some(AutoCheckpointConfig {
            min_interval_secs: 1,
            ..AutoCheckpointConfig::default()
        }),
        wal_config: WALConfig {
            max_wal_size: limit,
            ..WALConfig::default()
        },
        ..DBConfig::default()
    };
    let db = Database::create_with_config(&root, config).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, body TEXT)");
    let wal = root.join("wal");
    let body = "x".repeat(400);
    let mut peak = 0;
    let mut prev = 0;
    let mut saw_checkpoint = false;
    for i in 0..1_000 {
        exec(&db, &format!("INSERT INTO t VALUES ({i}, '{body}')"));
        let now = dir_size(&wal);
        if now < prev {
            // 写入还没结束, WAL 就被切了一次 —— 触发线已经起作用
            saw_checkpoint = true;
        }
        prev = now;
        peak = peak.max(now);
    }
    assert!(
        peak > limit,
        "WAL 最多只到 {peak} 字节, 没过 {limit} 字节的线"
    );

    // 后台线程最少 10 秒看一次
    if !saw_checkpoint {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let now = dir_size(&wal);
            if now < prev / 2 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "WAL 有 {now} 字节, 比 {limit} 字节的线高出一倍多, 一分钟后仍没有 checkpoint"
            );
            std::thread::sleep(Duration::from_millis(500));
        }
    }
    assert_eq!(count(&db, "SELECT COUNT(*) FROM t"), 1_000);
    db.close().unwrap();
}
