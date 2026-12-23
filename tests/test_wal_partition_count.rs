//! 🔴 0.18.8 regression — a database opened with fewer write partitions than
//! it was written with lost what the other partitions still held.
//!
//! The log is a file per partition. `open` read the files `0..num_partitions`
//! only: opened with 2 after it was written with 4, the records of partitions
//! 2 and 3 — every row acknowledged since the last checkpoint, after a crash
//! — were never replayed, without an error, and the next checkpoint let them
//! go. Switching presets does this: `DBConfig::default()` has 4 partitions,
//! `for_robotics()` 2, `for_edge()` 1.
//!
//! Since 0.18.8 such an open is refused and says what to do. The database
//! opens with as many partitions as it was written with, and with more; and
//! with fewer once a checkpoint has cut the log.

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::Value;
use motedb::{DBConfig, MoteDB, QueryResult};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

const CHILD: &str = "MOTEDB_TEST_PARTITION_COUNT_CHILD";

fn run(executor: &QueryExecutor, sql: &str) -> QueryResult {
    let mut lexer = Lexer::new(sql);
    let tokens = lexer.tokenize().unwrap();
    let mut parser = Parser::new(tokens);
    let statement = parser.parse().unwrap();
    executor
        .execute_streaming(statement)
        .unwrap()
        .materialize()
        .unwrap()
}

fn ids(executor: &QueryExecutor) -> Vec<i64> {
    match run(executor, "SELECT id FROM t ORDER BY id") {
        QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(id) => *id,
                v => panic!("not an integer: {v:?}"),
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn open(path: &Path, partitions: u8) -> (Arc<MoteDB>, QueryExecutor) {
    let db = Arc::new(
        MoteDB::open_with_config(
            path,
            DBConfig {
                num_partitions: partitions,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    (db.clone(), QueryExecutor::new(db))
}

/// The log files of the database that hold records.
fn log_files(path: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(path.join("wal"))
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.metadata().unwrap().len() > 0)
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    names
}

/// Eight rows, each acknowledged on its own, row 3 deleted — then the
/// process dies the way a crash leaves it: no drop, nothing flushed.
fn write_and_die(path: &Path) -> ! {
    let db = Arc::new(MoteDB::create(path).unwrap());
    let executor = QueryExecutor::new(db.clone());
    run(&executor, "CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    for i in 1..=8 {
        run(&executor, &format!("INSERT INTO t VALUES ({i}, {i})"));
    }
    run(&executor, "DELETE FROM t WHERE id = 3");
    std::process::abort()
}

#[test]
fn fewer_partitions_than_the_log_has() {
    if let Ok(child_db) = std::env::var(CHILD) {
        write_and_die(Path::new(&child_db));
    }

    let dir = tempfile::TempDir::new().unwrap();
    let path: PathBuf = dir.path().join("d.mote");
    let status = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("fewer_partitions_than_the_log_has")
        .env(CHILD, &path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert!(!status.success(), "the child did not die");

    // One row per partition at least: the log holds all four files.
    assert_eq!(
        log_files(&path),
        vec![
            "partition_0.wal",
            "partition_1.wal",
            "partition_2.wal",
            "partition_3.wal"
        ]
    );

    // Fewer partitions than that: refused, and the message says what to do.
    for partitions in [1u8, 2] {
        let err = MoteDB::open_with_config(
            &path,
            DBConfig {
                num_partitions: partitions,
                ..Default::default()
            },
        )
        .err()
        .expect("opened with fewer partitions than the log has: the rows of the other partitions are never replayed");
        let message = err.to_string();
        assert!(
            message.contains(&format!("num_partitions = {partitions}"))
                && message.contains("num_partitions = 4"),
            "{message}"
        );
    }

    // As written, and more: every row is there.
    for partitions in [4u8, 8, 16] {
        let (_, executor) = open(&path, partitions);
        assert_eq!(ids(&executor), vec![1, 2, 4, 5, 6, 7, 8], "{partitions}");
    }

    // A checkpoint cuts the log; fewer partitions are fine from then on.
    {
        let (db, executor) = open(&path, 4);
        db.checkpoint_full().unwrap();
        assert_eq!(ids(&executor), vec![1, 2, 4, 5, 6, 7, 8]);
    }
    assert_eq!(log_files(&path), Vec::<String>::new());
    for partitions in [1u8, 2, 4] {
        let (_, executor) = open(&path, partitions);
        assert_eq!(ids(&executor), vec![1, 2, 4, 5, 6, 7, 8], "{partitions}");
    }
}
