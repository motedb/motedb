//! 🔴 0.18.8 regression — rows deleted (or updated) from a multi-row INSERT
//! came back with their old values after a reopen.
//!
//! A multi-row INSERT wrote all of its WAL records to partition 0 (one
//! fsync); the DELETE of one of those rows went to the row's own partition.
//! Replay walked the partitions in HashMap order — a different one at every
//! open — and gave out its timestamps in replay order, newest wins. Whenever
//! partition 0 came last, the INSERT was on top and the row was back.
//!
//! Opening a database was one roll of the dice on 0.18.7: with four
//! partitions one open in four replayed partition 0 first and was right. So
//! every case below opens that many times.
//!
//! The sessions here are the CLI's: the engine itself, dropped at the end —
//! no checkpoint, the WAL is what the next open replays. (`Database` closes
//! on drop, which checkpoints; a session that ends in `close()` was never
//! affected.)

#[path = "common/mod.rs"]
mod common;
use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::txn::wal::{WALManager, WALRecord};
use motedb::types::Value;
use motedb::{MoteDB, QueryResult};
use std::path::Path;
use std::sync::Arc;

const OPENS: usize = 24;

/// The rows of `t` once 2 and 5 are gone: `v` is ten times the id.
const KEPT: [i64; 6] = [1, 3, 4, 6, 7, 8];

struct Session {
    _db: Arc<MoteDB>,
    executor: QueryExecutor,
}

impl Session {
    fn start(path: &Path, create: bool) -> Self {
        let db = Arc::new(
            if create {
                MoteDB::create(path)
            } else {
                MoteDB::open(path)
            }
            .unwrap(),
        );
        let executor = QueryExecutor::new(db.clone());
        Self { _db: db, executor }
    }

    fn run(&self, sql: &str) -> QueryResult {
        let mut lexer = Lexer::new(sql);
        let tokens = lexer.tokenize().unwrap();
        let mut parser = Parser::new(tokens);
        let statement = parser.parse().unwrap();
        self.executor
            .execute_streaming(statement)
            .unwrap()
            .materialize()
            .unwrap()
    }

    fn rows(&self, sql: &str) -> Vec<Vec<Value>> {
        match self.run(sql) {
            QueryResult::Select { rows, .. } => rows,
            _ => Vec::new(),
        }
    }

    fn count(&self, sql: &str) -> usize {
        self.rows(sql).len()
    }
}

fn id_v(row: &[Value]) -> (i64, i64) {
    match (&row[0], &row[1]) {
        (Value::Integer(id), Value::Integer(v)) => (*id, *v),
        (id, v) => panic!("not integers: {id:?} {v:?}"),
    }
}

/// `t (id INT PRIMARY KEY, v INT)` with eight rows in ONE statement.
fn create_with_multi_row_insert(path: &Path) -> Session {
    let session = Session::start(path, true);
    session.run("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    session.run(
        "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60), (7, 70), (8, 80)",
    );
    session
}

fn assert_kept(session: &Session, open: usize) {
    let got: Vec<(i64, i64)> = session
        .rows("SELECT id, v FROM t ORDER BY id")
        .iter()
        .map(|r| id_v(r))
        .collect();
    let expected: Vec<(i64, i64)> = KEPT.iter().map(|id| (*id, id * 10)).collect();
    assert_eq!(
        got, expected,
        "open {open}: rows deleted from the multi-row INSERT are back"
    );
}

/// INSERT and DELETE in one session.
#[test]
fn rows_deleted_from_a_multi_row_insert_stay_deleted() {
    for open in 1..=OPENS {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("d.mote");
        {
            let session = create_with_multi_row_insert(&path);
            session.run("DELETE FROM t WHERE id IN (2, 5)");
            assert_eq!(session.count("SELECT * FROM t"), 6);
            drop(session);
        }
        let session = Session::start(&path, false);
        assert_kept(&session, open);
    }
}

/// UPDATE after a multi-row INSERT: the new values survive the reopen.
#[test]
fn rows_updated_after_a_multi_row_insert_keep_their_new_values() {
    for open in 1..=OPENS {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("d.mote");
        {
            let session = create_with_multi_row_insert(&path);
            session.run("UPDATE t SET v = v + 1 WHERE id IN (2, 5)");
            assert_eq!(session.count("SELECT * FROM t WHERE v IN (21, 51)"), 2);
            drop(session);
        }
        let session = Session::start(&path, false);
        let got: Vec<i64> = session
            .rows("SELECT id FROM t WHERE v = id * 10 + 1 ORDER BY id")
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(id) => *id,
                v => panic!("not an integer: {v:?}"),
            })
            .collect();
        assert_eq!(
            got,
            vec![2, 5],
            "open {open}: the UPDATE was undone by the reopen"
        );
        assert_eq!(session.count("SELECT * FROM t"), 8);
    }
}

/// The multi-row INSERT in one session, the DELETE in a later one.
#[test]
fn rows_deleted_in_a_later_session_stay_deleted() {
    for open in 1..=OPENS {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("d.mote");
        drop(create_with_multi_row_insert(&path));
        {
            let session = Session::start(&path, false);
            session.run("DELETE FROM t WHERE id IN (2, 5)");
            assert_eq!(session.count("SELECT * FROM t"), 6);
            drop(session);
        }
        let session = Session::start(&path, false);
        assert_kept(&session, open);
    }
}

/// Rewrite the WAL of a database left behind the way 0.18.7 left it: every
/// record of a multi-row INSERT in partition 0, the DELETEs under the row's
/// own partition.
fn rewrite_wal_as_0_18_7(path: &Path) {
    let wal_dir = path.join("wal");
    let (inserts, deletes) = {
        let manager = WALManager::open(&wal_dir, 4).unwrap();
        let mut inserts = Vec::new();
        let mut deletes = Vec::new();
        for records in manager.recover().unwrap().into_values() {
            for record in records {
                match &record {
                    WALRecord::Insert { .. }
                    | WALRecord::InsertRaw { .. }
                    | WALRecord::InsertRawArc { .. } => inserts.push(record),
                    WALRecord::Delete { partition, .. }
                    | WALRecord::DeleteRaw { partition, .. } => deletes.push((*partition, record)),
                    _ => {}
                }
            }
        }
        (inserts, deletes)
    };
    assert_eq!(inserts.len(), 8, "the WAL must still hold the INSERT");
    assert_eq!(deletes.len(), 2, "the WAL must still hold the DELETEs");
    for partition in 0..4u8 {
        std::fs::remove_file(wal_dir.join(format!("partition_{partition}.wal"))).unwrap();
    }
    let manager = WALManager::create(&wal_dir, 4).unwrap();
    manager.batch_append(0, inserts).unwrap();
    for (partition, record) in deletes {
        manager.batch_append(partition, vec![record]).unwrap();
    }
    manager.shutdown();
}

/// A database whose WAL 0.18.7 wrote opens the same way every time: the
/// batch INSERT was first, the DELETEs after it.
#[test]
fn wal_written_by_0_18_7_opens_the_same_way_every_time() {
    for open in 1..=OPENS {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("d.mote");
        {
            let session = create_with_multi_row_insert(&path);
            session.run("DELETE FROM t WHERE id IN (2, 5)");
            drop(session);
        }
        rewrite_wal_as_0_18_7(&path);
        let session = Session::start(&path, false);
        assert_kept(&session, open);
    }
}

/// A transaction writes its records under several partitions in one batch:
/// all of it is there after a reopen, in order.
#[test]
fn transaction_over_several_partitions_survives_reopen() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("d.mote");
    {
        let session = Session::start(&path, true);
        session.run("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
        session.run("BEGIN");
        session.run("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)");
        session.run("UPDATE t SET v = 99 WHERE id IN (1, 4, 6)");
        // Deleted and inserted again inside the transaction.
        session.run("DELETE FROM t WHERE id = 3");
        session.run("INSERT INTO t VALUES (3, 33)");
        session.run("DELETE FROM t WHERE id = 2");
        session.run("COMMIT");
        drop(session);
    }
    for _ in 0..4 {
        let session = Session::start(&path, false);
        let got: Vec<(i64, i64)> = session
            .rows("SELECT id, v FROM t ORDER BY id")
            .iter()
            .map(|r| id_v(r))
            .collect();
        assert_eq!(got, vec![(1, 99), (3, 33), (4, 99), (5, 50), (6, 99)]);
    }
}
